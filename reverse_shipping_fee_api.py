"""
reverse_shipping_fee_dashboard.py  (importable as `main` if you want to run it standalone)

Single-file FastAPI router that powers a "Reverse Shipping Fee Comparison"
dashboard (KPI cards, avg-fee-by-weight-slab bar chart, weight-slab
distribution donut, fee-by-price-range chart, top-categories-by-change
chart, and a paginated/filterable/searchable table) FROM ONE ENDPOINT.

Mirrors rate_card_dashboard.py (the Fixed Fee router) but adapted to the
Reverse Shipping Fee sheet shape:
  - group key is (l1_category, l2_category, weight_slab, weight) instead
    of (l1_category, l2_category, seller_tier)
  - the range column is "price" instead of "order_item_value"
  - there are THREE fee metrics per row (local, zonal, national) instead
    of one ("fee_charged"), so every chart/KPI facet is tripled

Mongo document shape (one row per atomic Price bracket, matching the
"reverse_shipping_fee_comparison.xlsx" output of compare_reverse_shipping_fee.py):
{
  "_id": ObjectId,
  "l1_category": "3D Camera in Cameras",
  "l2_category": "Cameras and Accessories | three_d_camera",
  "weight_slab": "0.5kg - 1kg",
  "weight": "Every +0.5kg",                 # or "For 0.5kg" etc.
  "price_today":     {"min": 0, "max": 500, "original": "₹0 - ₹500"},
  "local_fee_today": 0,
  "zonal_fee_today": 0,
  "national_fee_today": 0,
  "price_yesterday": {"min": 0, "max": 1000, "original": "₹0 - ₹1000"},
  "local_fee_yesterday": 0,
  "zonal_fee_yesterday": 0,
  "national_fee_yesterday": 0,
  "local_difference": 0,
  "zonal_difference": 0,
  "national_difference": 0,
  "variance": false,                        # true if ANY of the 3 differences != 0
  "range_source": "Both",                   # Both | Today only | Yesterday only
  "_uploaded_at": ISODate,
  "_source_file": "reverse_shipping_fee_comparison.xlsx"
}

HOW TO PLUG THIS INTO YOUR EXISTING (ALREADY RUNNING) APP
-----------------------------------------------------------
    from reverse_shipping_fee_dashboard import reverseShippingFeeRouter
    app.include_router(reverseShippingFeeRouter)

and make sure these env vars are set before startup (or edit the defaults below):
    MONGO_URI            e.g. mongodb://localhost:27017
    DATABASE_NAME         e.g. flipkart

Dependencies:
    pip install motor pydantic fastapi
"""

import os
import math
import re
import asyncio
from datetime import date, timedelta, datetime
from typing import Optional, List, Literal

from bson import ObjectId
from fastapi import APIRouter, Query, HTTPException
from motor.motor_asyncio import AsyncIOMotorClient
from pydantic import BaseModel, Field
import csv
import io
from fastapi.responses import StreamingResponse

# --------------------------------------------------------------------------
# Mongo connection (module-level, reused across requests -- do NOT create a
# new client per-request, Motor's client is meant to be a long-lived singleton)
# --------------------------------------------------------------------------
MONGO_URI = os.getenv("MONGO_URI")
MONGO_DB_NAME = os.getenv("RATE_CARD_DATABASE_NAME")

_client = AsyncIOMotorClient(MONGO_URI)
_db = _client[MONGO_DB_NAME]

COLLECTION_PREFIX = "reverse_shipping_fee"
COLLECTION_NAME_RE = re.compile(rf"^{COLLECTION_PREFIX}_(\d{{8}})_(\d{{8}})$")

reverseShippingFeeRouter = APIRouter(prefix="/dashboard/reverse-shipping-fee", tags=["reverse-shipping-fee-dashboard"])


class AvailableDate(BaseModel):
    today_date: str
    yesterday_date: str
    collection: str


# --------------------------------------------------------------------------
# Date -> collection resolution helpers
# --------------------------------------------------------------------------
def _collection_name_for(today: date) -> str:
    yesterday = today - timedelta(days=1)
    return f"{COLLECTION_PREFIX}_{today.strftime('%Y%m%d')}_{yesterday.strftime('%Y%m%d')}"


def _parse_today_date(today_date: str) -> date:
    try:
        return datetime.strptime(today_date, "%Y-%m-%d").date()
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail="today_date must be in YYYY-MM-DD format, e.g. 2026-08-01",
        )


def _model_to_dict(m: BaseModel) -> dict:
    """Works with both pydantic v1 (.dict()) and v2 (.model_dump())."""
    return m.model_dump() if hasattr(m, "model_dump") else m.dict()


async def _list_available_dates() -> List[AvailableDate]:
    """Every today_date that has a matching
    `reverse_shipping_fee_<today>_<yesterday>` collection, newest first."""
    all_names = await _db.list_collection_names()
    dated = []
    for n in all_names:
        m = COLLECTION_NAME_RE.match(n)
        if m:
            today_str, yesterday_str = m.group(1), m.group(2)
            d = datetime.strptime(today_str, "%Y%m%d").date()
            y = datetime.strptime(yesterday_str, "%Y%m%d").date()
            dated.append(
                AvailableDate(
                    today_date=d.isoformat(),
                    yesterday_date=y.isoformat(),
                    collection=n,
                )
            )
    dated.sort(key=lambda ad: ad.today_date, reverse=True)
    return dated


async def _resolve_collection(today_date: Optional[str]):
    """
    Given a `today_date` (YYYY-MM-DD) query param, works out the matching
    `reverse_shipping_fee_<today>_<yesterday>` collection, verifies it
    actually exists, and returns (motor_collection, collection_name, resolved_date).

    If today_date is omitted, falls back to the most recent available
    reverse_shipping_fee_* collection.

    On any failure to resolve a collection, raises HTTPException whose
    `detail` includes `available_dates` so the frontend can immediately show
    the user which dates actually have data, no second request needed.
    """
    if today_date:
        d = _parse_today_date(today_date)
        name = _collection_name_for(d)
        exists = await _db.list_collection_names(filter={"name": name})
        if not exists:
            available = await _list_available_dates()
            raise HTTPException(
                status_code=404,
                detail={
                    "message": f"No data found for today",
                    "available_dates": [_model_to_dict(ad) for ad in available],
                },
            )
        return _db[name], name, d

    # no date given -> use the most recent available collection
    available = await _list_available_dates()
    if not available:
        raise HTTPException(
            status_code=404,
            detail={
                "message": "No data found for the most recent available date.",
                "available_dates": [_model_to_dict(ad) for ad in available],
            },
        )
    latest = available[0]
    return _db[latest.collection], latest.collection, date.fromisoformat(latest.today_date)


# --------------------------------------------------------------------------
# Response models
# --------------------------------------------------------------------------
class KPIs(BaseModel):
    filtered_records: int
    total_records: int

    avg_local_fee_today: float
    avg_local_fee_yesterday: float
    avg_local_change: float

    avg_zonal_fee_today: float
    avg_zonal_fee_yesterday: float
    avg_zonal_change: float

    avg_national_fee_today: float
    avg_national_fee_yesterday: float
    avg_national_change: float

    rows_with_variance: int
    rows_with_variance_pct: float
    categories_with_increase: int


class WeightSlabFeeBar(BaseModel):
    weight_slab: str
    avg_local_fee_today: float
    avg_local_fee_yesterday: float
    avg_zonal_fee_today: float
    avg_zonal_fee_yesterday: float
    avg_national_fee_today: float
    avg_national_fee_yesterday: float
    count: int


class WeightSlabDistributionSlice(BaseModel):
    weight_slab: str
    count: int


class PriceRangeFeeBar(BaseModel):
    price_range: str
    avg_local_fee_today: float
    avg_local_fee_yesterday: float
    avg_zonal_fee_today: float
    avg_zonal_fee_yesterday: float
    avg_national_fee_today: float
    avg_national_fee_yesterday: float
    count: int


class TopCategoryChange(BaseModel):
    l1_category: str
    avg_change: float
    count: int


class TableRow(BaseModel):
    id: str
    l1_category: str
    l2_category: Optional[str] = None
    weight_slab: Optional[str] = None
    weight: Optional[str] = None
    price_range_today: Optional[str] = None
    price_range_yesterday: Optional[str] = None
    local_fee_today: Optional[float] = None
    zonal_fee_today: Optional[float] = None
    national_fee_today: Optional[float] = None
    local_fee_yesterday: Optional[float] = None
    zonal_fee_yesterday: Optional[float] = None
    national_fee_yesterday: Optional[float] = None
    local_difference: Optional[float] = None
    zonal_difference: Optional[float] = None
    national_difference: Optional[float] = None
    variance: Optional[bool] = None
    range_source: Optional[str] = None


class TableBlock(BaseModel):
    rows: List[TableRow]
    page: int
    page_size: int
    total_rows: int
    total_pages: int


class DashboardResponse(BaseModel):
    resolved_date: str
    collection: str
    kpis: KPIs
    fee_by_weight_slab: List[WeightSlabFeeBar]
    weight_slab_distribution: List[WeightSlabDistributionSlice]
    fee_by_price_range: List[PriceRangeFeeBar]
    top_categories_by_change: List[TopCategoryChange]
    table: TableBlock
    filters_applied: dict


class FilterOptionsResponse(BaseModel):
    resolved_date: str
    collection: str
    available_dates: List[AvailableDate]
    l1_categories: List[str]
    l2_categories: List[str]
    weight_slabs: List[str]
    weights: List[str]
    price_ranges: List[str]


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def _round2(v) -> float:
    if v is None:
        return 0.0
    return round(float(v), 2)


def _build_match_stage(
    category_level: Optional[str],
    category_value: Optional[str],
    weight_slab: Optional[str],
    weight: Optional[str],
    price_range: Optional[str],
    keyword: Optional[str],
) -> dict:
    """Builds the $match filter shared by every facet, so KPIs/charts/table
    all reflect the SAME filtered slice."""
    match: dict = {}

    if category_value and category_value.lower() != "all":
        field = "l2_category" if (category_level or "l1").lower() == "l2" else "l1_category"
        match[field] = category_value

    if weight_slab and weight_slab.lower() != "all":
        match["weight_slab"] = weight_slab

    if weight and weight.lower() != "all":
        match["weight"] = {"$regex": f"^{re.escape(weight)}$", "$options": "i"}

    if price_range and price_range.lower() != "all":
        match["price_today.original"] = price_range

    if keyword:
        match["$or"] = [
            {"l1_category": {"$regex": re.escape(keyword), "$options": "i"}},
            {"l2_category": {"$regex": re.escape(keyword), "$options": "i"}},
        ]

    return match


# --------------------------------------------------------------------------
# Filter-options endpoint (populates the date picker + dropdowns in the filter bar)
# --------------------------------------------------------------------------
@reverseShippingFeeRouter.get("/filters", response_model=FilterOptionsResponse)
async def get_filter_options(
    today_date: Optional[str] = Query(
        None, description="YYYY-MM-DD. Which day's collection to read filter values from. Defaults to the most recent available date."
    ),
    category_level: Optional[Literal["l1", "l2"]] = Query(
        None, description="Which category field the current selection applies to: 'l1' or 'l2'. Defaults to 'l1' if category_value is given."
    ),
    category_value: Optional[str] = Query(
        None, description="Currently selected category value (from a prior /filters call), or 'all'/omitted for no scoping."
    ),
):
    """
    Returns everything the filter bar needs in one call:
    - available_dates: every today_date that has data, for the date picker
    - l1_categories: always unscoped (top-level dropdown)
    - l2_categories, weight_slabs, weights, price_ranges: scoped to the
      selected category (if category_level/category_value are provided),
      so the dependent dropdowns only ever show values that actually exist
      for that category.
    """
    collection, collection_name, resolved_date = await _resolve_collection(today_date)

    # Category-only match (weight_slab/weight/price_range/keyword left out on
    # purpose -- this filter exists solely to scope the OTHER dropdowns to
    # whatever category is currently selected).
    category_match = _build_match_stage(category_level, category_value, None, None, None, None)

    available_dates_task = _list_available_dates()
    l1_task = collection.distinct("l1_category")  # top-level dropdown: always unscoped
    l2_task = collection.distinct("l2_category", category_match)
    weight_slab_task = collection.distinct("weight_slab", category_match)
    weight_task = collection.distinct("weight", category_match)
    price_range_task = collection.distinct("price_today.original", category_match)

    (
        available_dates,
        l1_categories,
        l2_categories,
        weight_slabs,
        weights,
        price_ranges,
    ) = await asyncio.gather(
        available_dates_task, l1_task, l2_task, weight_slab_task, weight_task, price_range_task
    )

    def _clean_sorted(values, numeric_sort=False):
        cleaned = [v for v in values if v not in (None, "")]
        if numeric_sort:
            def _key(s):
                m = re.search(r"\d+(\.\d+)?", s.replace(",", ""))
                return float(m.group()) if m else 0.0
            return sorted(cleaned, key=_key)
        return sorted(cleaned, key=lambda s: s.lower())

    return FilterOptionsResponse(
        resolved_date=resolved_date.isoformat(),
        collection=collection_name,
        available_dates=available_dates,
        l1_categories=_clean_sorted(l1_categories),
        l2_categories=_clean_sorted(l2_categories),
        weight_slabs=_clean_sorted(weight_slabs, numeric_sort=True),
        weights=_clean_sorted(weights),
        price_ranges=_clean_sorted(price_ranges, numeric_sort=True),
    )
# --------------------------------------------------------------------------
# THE single combined endpoint
# --------------------------------------------------------------------------
@reverseShippingFeeRouter.get("/comparison", response_model=DashboardResponse)
async def get_reverse_shipping_fee_dashboard(
    today_date: Optional[str] = Query(
        None, description="YYYY-MM-DD. Selects the 'reverse_shipping_fee_<today>_<yesterday>' collection to query. Defaults to the most recent available date."
    ),
    category_level: Optional[Literal["l1", "l2"]] = Query(
        None, description="Which category field to filter on: 'l1' (l1_category) or 'l2' (l2_category). Defaults to 'l1' if a category_value is given."
    ),
    category_value: Optional[str] = Query(
        None, description="Exact category value to filter to (get valid values from GET /filters), or 'all'"
    ),
    weight_slab: Optional[str] = Query(None, description="Exact weight slab, e.g. '0.5kg - 1kg', or 'all'"),
    weight: Optional[str] = Query(None, description="Exact weight label, e.g. 'For 0.5kg' / 'Every +0.5kg', or 'all'"),
    price_range: Optional[str] = Query(None, description="Exact price bucket string, e.g. '₹0 - ₹500', or 'all'"),
    keyword: Optional[str] = Query(None, description="Free-text search across category fields"),
    sort_by: Literal[
        "l1_category",
        "l2_category",
        "local_difference",
        "zonal_difference",
        "national_difference",
        "local_fee_today",
        "zonal_fee_today",
        "national_fee_today",
        "local_fee_yesterday",
        "zonal_fee_yesterday",
        "national_fee_yesterday",
    ] = Query("l1_category", description="Column to sort the table rows by"),
    sort_dir: Literal["asc", "desc"] = Query("asc"),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
):
    """
    Returns EVERYTHING the dashboard needs in one payload:
    KPI cards, avg-fee-by-weight-slab bars, weight-slab distribution donut,
    fee-by-price-range bars, top-10 categories by avg change, and one page
    of the filtered table.

    Uses a single MongoDB aggregation pipeline with $facet so all pieces are
    computed from one query against one filtered document set.
    """
    collection, collection_name, resolved_date = await _resolve_collection(today_date)

    match_stage = _build_match_stage(category_level, category_value, weight_slab, weight, price_range, keyword)

    sort_field_map = {
        "l1_category": "l1_category",
        "l2_category": "l2_category",
        "local_difference": "local_difference",
        "zonal_difference": "zonal_difference",
        "national_difference": "national_difference",
        "local_fee_today": "local_fee_today",
        "zonal_fee_today": "zonal_fee_today",
        "national_fee_today": "national_fee_today",
        "local_fee_yesterday": "local_fee_yesterday",
        "zonal_fee_yesterday": "zonal_fee_yesterday",
        "national_fee_yesterday": "national_fee_yesterday",
    }
    sort_field = sort_field_map[sort_by]
    sort_dir_val = 1 if sort_dir == "asc" else -1
    skip = (page - 1) * page_size

    pipeline = [
        {"$match": match_stage} if match_stage else {"$match": {}},
        {
            "$facet": {
                # ---- KPI summary row ----
                "summary": [
                    {
                        "$group": {
                            "_id": None,
                            "count": {"$sum": 1},
                            "avg_local_fee_today": {"$avg": "$local_fee_today"},
                            "avg_local_fee_yesterday": {"$avg": "$local_fee_yesterday"},
                            "avg_local_change": {"$avg": "$local_difference"},
                            "avg_zonal_fee_today": {"$avg": "$zonal_fee_today"},
                            "avg_zonal_fee_yesterday": {"$avg": "$zonal_fee_yesterday"},
                            "avg_zonal_change": {"$avg": "$zonal_difference"},
                            "avg_national_fee_today": {"$avg": "$national_fee_today"},
                            "avg_national_fee_yesterday": {"$avg": "$national_fee_yesterday"},
                            "avg_national_change": {"$avg": "$national_difference"},
                            "rows_with_variance": {
                                "$sum": {"$cond": [{"$eq": ["$variance", True]}, 1, 0]}
                            },
                        }
                    }
                ],
                # ---- distinct L1 categories with any metric increase ----
                "categories_with_increase": [
                    {
                        "$match": {
                            "$or": [
                                {"local_difference": {"$gt": 0}},
                                {"zonal_difference": {"$gt": 0}},
                                {"national_difference": {"$gt": 0}},
                            ]
                        }
                    },
                    {"$group": {"_id": "$l1_category"}},
                    {"$count": "n"},
                ],
                # ---- bar chart: avg fee by weight slab, today vs yesterday, x3 metrics ----
                "fee_by_weight_slab": [
                    {
                        "$group": {
                            "_id": "$weight_slab",
                            "avg_local_fee_today": {"$avg": "$local_fee_today"},
                            "avg_local_fee_yesterday": {"$avg": "$local_fee_yesterday"},
                            "avg_zonal_fee_today": {"$avg": "$zonal_fee_today"},
                            "avg_zonal_fee_yesterday": {"$avg": "$zonal_fee_yesterday"},
                            "avg_national_fee_today": {"$avg": "$national_fee_today"},
                            "avg_national_fee_yesterday": {"$avg": "$national_fee_yesterday"},
                            "count": {"$sum": 1},
                        }
                    },
                    {"$sort": {"_id": 1}},
                ],
                # ---- donut chart: record count by weight slab ----
                "weight_slab_distribution": [
                    {"$group": {"_id": "$weight_slab", "count": {"$sum": 1}}},
                    {"$sort": {"count": -1}},
                ],
                # ---- bar chart: avg fee by price bucket, x3 metrics ----
                "fee_by_price_range": [
                    {
                        "$group": {
                            "_id": "$price_today.original",
                            "avg_local_fee_today": {"$avg": "$local_fee_today"},
                            "avg_local_fee_yesterday": {"$avg": "$local_fee_yesterday"},
                            "avg_zonal_fee_today": {"$avg": "$zonal_fee_today"},
                            "avg_zonal_fee_yesterday": {"$avg": "$zonal_fee_yesterday"},
                            "avg_national_fee_today": {"$avg": "$national_fee_today"},
                            "avg_national_fee_yesterday": {"$avg": "$national_fee_yesterday"},
                            "count": {"$sum": 1},
                        }
                    },
                    {"$sort": {"_id": 1}},
                ],
                # ---- top 10 categories by avg change (averaged across all 3 metrics) ----
                "top_categories_by_change": [
                    {
                        "$group": {
                            "_id": "$l1_category",
                            "avg_local_change": {"$avg": "$local_difference"},
                            "avg_zonal_change": {"$avg": "$zonal_difference"},
                            "avg_national_change": {"$avg": "$national_difference"},
                            "count": {"$sum": 1},
                        }
                    },
                    {
                        "$addFields": {
                            "avg_change": {
                                "$avg": ["$avg_local_change", "$avg_zonal_change", "$avg_national_change"]
                            }
                        }
                    },
                    {"$sort": {"avg_change": -1}},
                    {"$limit": 10},
                ],
                # ---- paginated table rows ----
                "table_rows": [
                    {"$sort": {sort_field: sort_dir_val}},
                    {"$skip": skip},
                    {"$limit": page_size},
                    {
                        "$project": {
                            "_id": 1,
                            "l1_category": 1,
                            "l2_category": 1,
                            "weight_slab": 1,
                            "weight": 1,
                            "price_range_today": "$price_today.original",
                            "price_range_yesterday": "$price_yesterday.original",
                            "local_fee_today": 1,
                            "zonal_fee_today": 1,
                            "national_fee_today": 1,
                            "local_fee_yesterday": 1,
                            "zonal_fee_yesterday": 1,
                            "national_fee_yesterday": 1,
                            "local_difference": 1,
                            "zonal_difference": 1,
                            "national_difference": 1,
                            "variance": 1,
                            "range_source": 1,
                        }
                    },
                ],
                "table_total": [{"$count": "n"}],
            }
        },
    ]

    # also need the grand total (unfiltered) for the "of N total" KPI
    total_records = await collection.estimated_document_count()

    cursor = collection.aggregate(pipeline)
    result = await cursor.to_list(length=1)
    if not result:
        raise HTTPException(status_code=500, detail="Aggregation returned no result")
    facets = result[0]

    summary = (facets.get("summary") or [{}])[0]
    filtered_count = summary.get("count", 0)
    rows_with_variance = summary.get("rows_with_variance", 0)
    pct_variance = (rows_with_variance / filtered_count * 100) if filtered_count else 0.0
    categories_with_increase = (facets.get("categories_with_increase") or [{"n": 0}])[0].get("n", 0)

    kpis = KPIs(
        filtered_records=filtered_count,
        total_records=total_records,
        avg_local_fee_today=_round2(summary.get("avg_local_fee_today")),
        avg_local_fee_yesterday=_round2(summary.get("avg_local_fee_yesterday")),
        avg_local_change=_round2(summary.get("avg_local_change")),
        avg_zonal_fee_today=_round2(summary.get("avg_zonal_fee_today")),
        avg_zonal_fee_yesterday=_round2(summary.get("avg_zonal_fee_yesterday")),
        avg_zonal_change=_round2(summary.get("avg_zonal_change")),
        avg_national_fee_today=_round2(summary.get("avg_national_fee_today")),
        avg_national_fee_yesterday=_round2(summary.get("avg_national_fee_yesterday")),
        avg_national_change=_round2(summary.get("avg_national_change")),
        rows_with_variance=rows_with_variance,
        rows_with_variance_pct=_round2(pct_variance),
        categories_with_increase=categories_with_increase,
    )

    fee_by_weight_slab = [
        WeightSlabFeeBar(
            weight_slab=row["_id"] or "unknown",
            avg_local_fee_today=_round2(row.get("avg_local_fee_today")),
            avg_local_fee_yesterday=_round2(row.get("avg_local_fee_yesterday")),
            avg_zonal_fee_today=_round2(row.get("avg_zonal_fee_today")),
            avg_zonal_fee_yesterday=_round2(row.get("avg_zonal_fee_yesterday")),
            avg_national_fee_today=_round2(row.get("avg_national_fee_today")),
            avg_national_fee_yesterday=_round2(row.get("avg_national_fee_yesterday")),
            count=row.get("count", 0),
        )
        for row in facets.get("fee_by_weight_slab", [])
    ]

    weight_slab_distribution = [
        WeightSlabDistributionSlice(weight_slab=row["_id"] or "unknown", count=row.get("count", 0))
        for row in facets.get("weight_slab_distribution", [])
    ]

    fee_by_price_range = [
        PriceRangeFeeBar(
            price_range=row["_id"] or "unknown",
            avg_local_fee_today=_round2(row.get("avg_local_fee_today")),
            avg_local_fee_yesterday=_round2(row.get("avg_local_fee_yesterday")),
            avg_zonal_fee_today=_round2(row.get("avg_zonal_fee_today")),
            avg_zonal_fee_yesterday=_round2(row.get("avg_zonal_fee_yesterday")),
            avg_national_fee_today=_round2(row.get("avg_national_fee_today")),
            avg_national_fee_yesterday=_round2(row.get("avg_national_fee_yesterday")),
            count=row.get("count", 0),
        )
        for row in facets.get("fee_by_price_range", [])
    ]

    top_categories_by_change = [
        TopCategoryChange(
            l1_category=row["_id"] or "unknown",
            avg_change=_round2(row.get("avg_change")),
            count=row.get("count", 0),
        )
        for row in facets.get("top_categories_by_change", [])
    ]

    table_total = (facets.get("table_total") or [{"n": 0}])[0].get("n", 0)
    table_rows = [
        TableRow(
            id=str(row["_id"]),
            l1_category=row.get("l1_category", ""),
            l2_category=row.get("l2_category"),
            weight_slab=row.get("weight_slab"),
            weight=row.get("weight"),
            price_range_today=row.get("price_range_today"),
            price_range_yesterday=row.get("price_range_yesterday"),
            local_fee_today=row.get("local_fee_today"),
            zonal_fee_today=row.get("zonal_fee_today"),
            national_fee_today=row.get("national_fee_today"),
            local_fee_yesterday=row.get("local_fee_yesterday"),
            zonal_fee_yesterday=row.get("zonal_fee_yesterday"),
            national_fee_yesterday=row.get("national_fee_yesterday"),
            local_difference=row.get("local_difference"),
            zonal_difference=row.get("zonal_difference"),
            national_difference=row.get("national_difference"),
            variance=row.get("variance"),
            range_source=row.get("range_source"),
        )
        for row in facets.get("table_rows", [])
    ]

    table = TableBlock(
        rows=table_rows,
        page=page,
        page_size=page_size,
        total_rows=table_total,
        total_pages=max(1, math.ceil(table_total / page_size)) if table_total else 1,
    )

    return DashboardResponse(
        resolved_date=resolved_date.isoformat(),
        collection=collection_name,
        kpis=kpis,
        fee_by_weight_slab=fee_by_weight_slab,
        weight_slab_distribution=weight_slab_distribution,
        fee_by_price_range=fee_by_price_range,
        top_categories_by_change=top_categories_by_change,
        table=table,
        filters_applied={
            "category_level": category_level,
            "category_value": category_value,
            "weight_slab": weight_slab,
            "weight": weight,
            "price_range": price_range,
            "keyword": keyword,
            "sort_by": sort_by,
            "sort_dir": sort_dir,
        },
    )

# --------------------------------------------------------------------------
# Export endpoint (streams a CSV of the filtered table)
# --------------------------------------------------------------------------
@reverseShippingFeeRouter.get("/export")
async def export_reverse_shipping_fee_data(
    today_date: Optional[str] = Query(
        None, description="YYYY-MM-DD. Selects the collection to export. Defaults to the most recent available date."
    ),
    category_level: Optional[Literal["l1", "l2"]] = Query(None),
    category_value: Optional[str] = Query(None),
    weight_slab: Optional[str] = Query(None),
    weight: Optional[str] = Query(None),
    price_range: Optional[str] = Query(None),
    keyword: Optional[str] = Query(None),
    sort_by: Literal[
        "l1_category",
        "l2_category",
        "local_difference",
        "zonal_difference",
        "national_difference",
        "local_fee_today",
        "zonal_fee_today",
        "national_fee_today",
        "local_fee_yesterday",
        "zonal_fee_yesterday",
        "national_fee_yesterday",
    ] = Query("l1_category"),
    sort_dir: Literal["asc", "desc"] = Query("asc"),
):
    """
    Exports the filtered table data as a CSV file.
    Accepts the exact same filter/sort parameters as the main /comparison endpoint.
    Streams the CSV asynchronously to avoid memory issues with large datasets.
    """
    collection, collection_name, resolved_date = await _resolve_collection(today_date)
    match_stage = _build_match_stage(category_level, category_value, weight_slab, weight, price_range, keyword)

    sort_field_map = {
        "l1_category": "l1_category",
        "l2_category": "l2_category",
        "local_difference": "local_difference",
        "zonal_difference": "zonal_difference",
        "national_difference": "national_difference",
        "local_fee_today": "local_fee_today",
        "zonal_fee_today": "zonal_fee_today",
        "national_fee_today": "national_fee_today",
        "local_fee_yesterday": "local_fee_yesterday",
        "zonal_fee_yesterday": "zonal_fee_yesterday",
        "national_fee_yesterday": "national_fee_yesterday",
    }
    sort_field = sort_field_map[sort_by]
    sort_dir_val = 1 if sort_dir == "asc" else -1

    async def csv_generator():
        output = io.StringIO()
        # lineterminator="\n" prevents double-spacing issues in some CSV viewers
        writer = csv.writer(output, lineterminator="\n")
        
        # Define the CSV Headers
        headers = [
            "ID", "L1 Category", "L2 Category", "Weight Slab", "Weight",
            "Price Range Today", "Price Range Yesterday",
            "Local Fee Today", "Zonal Fee Today", "National Fee Today",
            "Local Fee Yesterday", "Zonal Fee Yesterday", "National Fee Yesterday",
            "Local Difference", "Zonal Difference", "National Difference",
            "Variance", "Range Source"
        ]
        writer.writerow(headers)
        yield "\ufeff" + output.getvalue()
        
        # Stream documents directly from MongoDB
        cursor = collection.find(match_stage).sort(sort_field, sort_dir_val)
        async for doc in cursor:
            output.seek(0)
            output.truncate(0)
            
            # Safely extract nested price strings
            price_today_orig = doc.get("price_today", {}).get("original", "") if isinstance(doc.get("price_today"), dict) else ""
            price_yest_orig = doc.get("price_yesterday", {}).get("original", "") if isinstance(doc.get("price_yesterday"), dict) else ""
            
            writer.writerow([
                str(doc.get("_id", "")),
                doc.get("l1_category", ""),
                doc.get("l2_category", ""),
                doc.get("weight_slab", ""),
                doc.get("weight", ""),
                price_today_orig,
                price_yest_orig,
                doc.get("local_fee_today", ""),
                doc.get("zonal_fee_today", ""),
                doc.get("national_fee_today", ""),
                doc.get("local_fee_yesterday", ""),
                doc.get("zonal_fee_yesterday", ""),
                doc.get("national_fee_yesterday", ""),
                doc.get("local_difference", ""),
                doc.get("zonal_difference", ""),
                doc.get("national_difference", ""),
                str(doc.get("variance", "")),
                doc.get("range_source", ""),
            ])
            yield output.getvalue()

    filename = f"reverse_shipping_fee_export_{resolved_date.isoformat()}.csv"
    
    return StreamingResponse(
        csv_generator(),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )