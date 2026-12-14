"""
rate_card_dashboard.py  (importable as `main` if you want to run it standalone)

Single-file FastAPI router that powers a "Rate Card Comparison" dashboard
(like the mockup: KPI cards, avg-fee-by-tier bar chart, tier distribution
donut, fee-by-order-value-range chart (now broken down BY TIER), top-
categories-by-change chart, and a paginated/filterable/searchable table)
FROM ONE ENDPOINT.

Mongo document shape assumed (from your sample):
{
  "_id": ObjectId,
  "l1_category": "Bedroom Set in Bedroom Furniture",
  "l2_category": "Home and Office Furniture | bedroom_set",
  "seller_tier": "bronze",
  "order_item_value_today":     {"min": 0, "max": 1500, "original": "₹0 - ₹1500"},
  "fee_charged_today": 15,
  "order_item_value_yesterday": {"min": 0, "max": 1500, "original": "₹0 - ₹1500"},
  "fee_charged_yesterday": 23,
  "difference": -8,          # today - yesterday (or yesterday - today, see NOTE below)
  "variance": true,
  "_uploaded_at": ISODate
}

HOW TO PLUG THIS INTO YOUR EXISTING (ALREADY RUNNING) APP
-----------------------------------------------------------
Your app already has its own main.py / app object and other routers. Just:

    from rate_card_dashboard import router as rate_card_router
    app.include_router(rate_card_router)

and make sure these env vars are set before startup (or edit the defaults below):
    MONGO_URI            e.g. mongodb://localhost:27017
    MONGO_DB_NAME         e.g. flipkart
    MONGO_COLLECTION     e.g. rate_card_comparison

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
MONGO_URI = os.getenv("MONGO_URI", "mongodb://localhost:27017")
MONGO_DB_NAME = os.getenv("RATE_CARD_DATABASE_NAME")
MONGO_COLLECTION = "fixed_fee_20260801_20260731"

_client = AsyncIOMotorClient(MONGO_URI)
_db = _client[MONGO_DB_NAME]
_collection = _db[MONGO_COLLECTION]

COLLECTION_PREFIX = "fixed_fee"
COLLECTION_NAME_RE = re.compile(rf"^{COLLECTION_PREFIX}_(\d{{8}})_(\d{{8}})$")


fixedFeeRouter = APIRouter(prefix="/dashboard/fixed-fee", tags=["fixed-fee-dashboard"])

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
    """Every today_date that has a matching `rate_card_<today>_<yesterday>`
    collection, newest first. Used both by /filters and by error responses
    so the frontend always knows which dates are actually selectable."""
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
    `rate_card_<today>_<yesterday>` collection, verifies it actually exists,
    and returns (motor_collection, collection_name, resolved_date).

    If today_date is omitted, falls back to the most recent available
    rate_card_* collection (so the dashboard has sensible data on first load
    without the frontend having to know what dates exist yet).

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
                "message": f"No data found for the most recent available date.",
                "available_dates": [_model_to_dict(ad) for ad in available],
            },
        )
    latest = available[0]
    return _db[latest.collection], latest.collection, date.fromisoformat(latest.today_date)


# --------------------------------------------------------------------------
# Response models (documented shape of the single combined response)
# --------------------------------------------------------------------------
class KPIs(BaseModel):
    filtered_records: int
    total_records: int
    avg_fee_today: float
    avg_fee_yesterday: float
    avg_change: float
    rows_with_fee_increase: int
    rows_with_fee_increase_pct: float
    categories_with_increase: int


class TierFeeBar(BaseModel):
    seller_tier: str
    avg_fee_today: float
    avg_fee_yesterday: float
    count: int


class TierDistributionSlice(BaseModel):
    seller_tier: str
    count: int


# NEW: one tier's stats within a single order-value bucket
class ValueRangeTierBreakdown(BaseModel):
    seller_tier: str
    avg_fee_today: float
    avg_fee_yesterday: float
    count: int


# CHANGED: order-value bucket now carries a tier-wise breakdown instead of
# a single flattened avg. `count` is the bucket's total across all tiers.
class ValueRangeBar(BaseModel):
    order_value_range: str
    count: int
    tiers: List[ValueRangeTierBreakdown]


class TopCategoryChange(BaseModel):
    l1_category: str
    avg_change: float
    count: int


class TableRow(BaseModel):
    id: str
    l1_category: str
    l2_category: Optional[str] = None
    seller_tier: Optional[str] = None
    order_value_range: Optional[str] = None
    fee_today: Optional[float] = None
    fee_yesterday: Optional[float] = None
    difference: Optional[float] = None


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
    fee_by_tier: List[TierFeeBar]
    tier_distribution: List[TierDistributionSlice]
    fee_by_value_range: List[ValueRangeBar]
    top_categories_by_change: List[TopCategoryChange]
    table: TableBlock
    filters_applied: dict


class FilterOptionsResponse(BaseModel):
    resolved_date: str
    collection: str
    available_dates: List[AvailableDate]
    l1_categories: List[str]
    l2_categories: List[str]
    seller_tiers: List[str]
    order_value_ranges: List[str]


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
    seller_tier: Optional[str],
    order_value_range: Optional[str],
    keyword: Optional[str],
) -> dict:
    """Builds the $match filter shared by every facet, so KPIs/charts/table
    all reflect the SAME filtered slice (mirrors the mockup's filter bar)."""
    match: dict = {}

    if category_value and category_value.lower() != "all":
        # category_level tells us which field to filter on: "l1" -> l1_category,
        # "l2" -> l2_category. Defaults to l1 if level omitted but a value given.
        field = "l2_category" if (category_level or "l1").lower() == "l2" else "l1_category"
        # exact match against the value returned by /filters (safer + faster
        # than a regex substring match, and avoids ambiguous partial matches)
        match[field] = category_value

    if seller_tier and seller_tier.lower() != "all":
        match["seller_tier"] = {"$regex": f"^{re.escape(seller_tier)}$", "$options": "i"}

    if order_value_range and order_value_range.lower() != "all":
        match["order_item_value_today.original"] = order_value_range

    if keyword:
        # keyword search is independent of the exact category_level/category_value
        # filter above, so a plain $or on top of `match` is safe here
        match["$or"] = [
            {"l1_category": {"$regex": re.escape(keyword), "$options": "i"}},
            {"l2_category": {"$regex": re.escape(keyword), "$options": "i"}},
        ]

    return match


# --------------------------------------------------------------------------
# Filter-options endpoint (populates the date picker + dropdowns in the filter bar)
# --------------------------------------------------------------------------
@fixedFeeRouter.get("/filters", response_model=FilterOptionsResponse)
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
    - l2_categories, seller_tiers, order_value_ranges: scoped to the
      selected category (if category_level/category_value are provided),
      so the dependent dropdowns only ever show values that actually exist
      for that category.
    """
    collection, collection_name, resolved_date = await _resolve_collection(today_date)

    # Category-only match (seller_tier/order_value_range/keyword left out on
    # purpose -- this filter exists solely to scope the OTHER dropdowns to
    # whatever category is currently selected).
    category_match = _build_match_stage(category_level, category_value, None, None, None)

    available_dates_task = _list_available_dates()
    l1_task = collection.distinct("l1_category")  # top-level dropdown: always unscoped
    l2_task = collection.distinct("l2_category", category_match)
    tier_task = collection.distinct("seller_tier", category_match)
    range_task = collection.distinct("order_item_value_today.original", category_match)

    available_dates, l1_categories, l2_categories, seller_tiers, order_value_ranges = await asyncio.gather(
        available_dates_task, l1_task, l2_task, tier_task, range_task
    )

    # drop nulls/empties and sort for a stable, predictable dropdown order
    def _clean_sorted(values, numeric_sort=False):
        cleaned = [v for v in values if v not in (None, "")]
        if numeric_sort:
            # sort "₹0 - ₹1500" style buckets by their leading number
            def _key(s):
                m = re.search(r"\d+", s.replace(",", ""))
                return int(m.group()) if m else 0
            return sorted(cleaned, key=_key)
        return sorted(cleaned, key=lambda s: s.lower())

    return FilterOptionsResponse(
        resolved_date=resolved_date.isoformat(),
        collection=collection_name,
        available_dates=available_dates,
        l1_categories=_clean_sorted(l1_categories),
        l2_categories=_clean_sorted(l2_categories),
        seller_tiers=_clean_sorted(seller_tiers),
        order_value_ranges=_clean_sorted(order_value_ranges, numeric_sort=True),
    )
# --------------------------------------------------------------------------
# THE single combined endpoint
# --------------------------------------------------------------------------
@fixedFeeRouter.get("/fixed-fee-comparison", response_model=DashboardResponse)
async def get_rate_card_dashboard(
    today_date: Optional[str] = Query(
        None, description="YYYY-MM-DD. Selects the 'rate_card_<today>_<yesterday>' collection to query. Defaults to the most recent available date."
    ),
    category_level: Optional[Literal["l1", "l2"]] = Query(
        None, description="Which category field to filter on: 'l1' (l1_category) or 'l2' (l2_category). Defaults to 'l1' if a category_value is given."
    ),
    category_value: Optional[str] = Query(
        None, description="Exact category value to filter to (get valid values from GET /filters), or 'all'"
    ),
    seller_tier: Optional[str] = Query(None, description="wood | bronze | silver | gold | platinum | all"),
    order_value_range: Optional[str] = Query(None, description="Exact bucket string, e.g. '₹0 - ₹1500', or 'all'"),
    keyword: Optional[str] = Query(None, description="Free-text search across category fields"),
    sort_by: Literal["l1_category", "difference", "fee_charged_today", "fee_charged_yesterday"] = Query(
        "l1_category", description="Column to sort the table rows by"
    ),
    sort_dir: Literal["asc", "desc"] = Query("asc"),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
):
    """
    Returns EVERYTHING the dashboard needs in one payload:
    KPI cards, avg-fee-by-tier bars, tier distribution donut, fee-by-value-range
    bars (now tier-wise per bucket), top-10 categories by avg change, and one
    page of the filtered table.

    Uses a single MongoDB aggregation pipeline with $facet so all the pieces
    are computed from one query against one filtered document set (fast &
    guaranteed to be consistent with each other).
    """
    collection, collection_name, resolved_date = await _resolve_collection(today_date)

    match_stage = _build_match_stage(category_level, category_value, seller_tier, order_value_range, keyword)

    sort_field_map = {
        "l1_category": "l1_category",
        "difference": "difference",
        "fee_charged_today": "fee_charged_today",
        "fee_charged_yesterday": "fee_charged_yesterday",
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
                            "avg_fee_today": {"$avg": "$fee_charged_today"},
                            "avg_fee_yesterday": {"$avg": "$fee_charged_yesterday"},
                            "avg_change": {"$avg": "$difference"},
                            "rows_with_increase": {
                                "$sum": {"$cond": [{"$gt": ["$difference", 0]}, 1, 0]}
                            },
                        }
                    }
                ],
                # ---- distinct categories with a positive change ----
                "categories_with_increase": [
                    {"$match": {"difference": {"$gt": 0}}},
                    {"$group": {"_id": "$l1_category"}},
                    {"$count": "n"},
                ],
                # ---- bar chart: avg fee by seller tier, today vs yesterday ----
                "fee_by_tier": [
                    {
                        "$group": {
                            "_id": "$seller_tier",
                            "avg_fee_today": {"$avg": "$fee_charged_today"},
                            "avg_fee_yesterday": {"$avg": "$fee_charged_yesterday"},
                            "count": {"$sum": 1},
                        }
                    },
                    {"$sort": {"_id": 1}},
                ],
                # ---- donut chart: record count by seller tier ----
                "tier_distribution": [
                    {"$group": {"_id": "$seller_tier", "count": {"$sum": 1}}},
                    {"$sort": {"count": -1}},
                ],
                # ---- bar chart: avg fee by order value bucket, BROKEN DOWN BY TIER ----
                # Stage 1: group by (range, tier) to get each tier's own avg
                # fee within that bucket. Stage 2: re-group by range only,
                # pushing each tier's stats into an array so the frontend
                # gets one bucket per range with a tiers[] breakdown instead
                # of one flattened average across all tiers.
                "fee_by_value_range": [
                    {
                        "$group": {
                            "_id": {
                                "range": "$order_item_value_today.original",
                                "tier": "$seller_tier",
                            },
                            "avg_fee_today": {"$avg": "$fee_charged_today"},
                            "avg_fee_yesterday": {"$avg": "$fee_charged_yesterday"},
                            "count": {"$sum": 1},
                        }
                    },
                    {
                        "$group": {
                            "_id": "$_id.range",
                            "count": {"$sum": "$count"},
                            "tiers": {
                                "$push": {
                                    "seller_tier": "$_id.tier",
                                    "avg_fee_today": "$avg_fee_today",
                                    "avg_fee_yesterday": "$avg_fee_yesterday",
                                    "count": "$count",
                                }
                            },
                        }
                    },
                    {"$sort": {"_id": 1}},
                ],
                # ---- top 10 categories by avg |change| ----
                "top_categories_by_change": [
                    {
                        "$group": {
                            "_id": "$l1_category",
                            "avg_change": {"$avg": "$difference"},
                            "count": {"$sum": 1},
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
                            "seller_tier": 1,
                            "order_value_range": "$order_item_value_today.original",
                            "fee_today": "$fee_charged_today",
                            "fee_yesterday": "$fee_charged_yesterday",
                            "difference": 1,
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
    rows_with_increase = summary.get("rows_with_increase", 0)
    pct_increase = (rows_with_increase / filtered_count * 100) if filtered_count else 0.0
    categories_with_increase = (facets.get("categories_with_increase") or [{"n": 0}])[0].get("n", 0)

    kpis = KPIs(
        filtered_records=filtered_count,
        total_records=total_records,
        avg_fee_today=_round2(summary.get("avg_fee_today")),
        avg_fee_yesterday=_round2(summary.get("avg_fee_yesterday")),
        avg_change=_round2(summary.get("avg_change")),
        rows_with_fee_increase=rows_with_increase,
        rows_with_fee_increase_pct=_round2(pct_increase),
        categories_with_increase=categories_with_increase,
    )

    fee_by_tier = [
        TierFeeBar(
            seller_tier=row["_id"] or "unknown",
            avg_fee_today=_round2(row.get("avg_fee_today")),
            avg_fee_yesterday=_round2(row.get("avg_fee_yesterday")),
            count=row.get("count", 0),
        )
        for row in facets.get("fee_by_tier", [])
    ]

    tier_distribution = [
        TierDistributionSlice(seller_tier=row["_id"] or "unknown", count=row.get("count", 0))
        for row in facets.get("tier_distribution", [])
    ]

    # NEW: build the tier-wise breakdown per order-value bucket. Tiers are
    # sorted alphabetically within each bucket so the frontend gets a
    # stable, predictable order across buckets (Mongo doesn't guarantee
    # $push order after a re-group).
    fee_by_value_range = [
        ValueRangeBar(
            order_value_range=row["_id"] or "unknown",
            count=row.get("count", 0),
            tiers=sorted(
                [
                    ValueRangeTierBreakdown(
                        seller_tier=t.get("seller_tier") or "unknown",
                        avg_fee_today=_round2(t.get("avg_fee_today")),
                        avg_fee_yesterday=_round2(t.get("avg_fee_yesterday")),
                        count=t.get("count", 0),
                    )
                    for t in row.get("tiers", [])
                ],
                key=lambda t: t.seller_tier,
            ),
        )
        for row in facets.get("fee_by_value_range", [])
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
            seller_tier=row.get("seller_tier"),
            order_value_range=row.get("order_value_range"),
            fee_today=row.get("fee_today"),
            fee_yesterday=row.get("fee_yesterday"),
            difference=row.get("difference"),
        )
        for row in facets.get("table_rows", [])
    ]

    table = TableBlock(
        rows=table_rows,
        page=page,
        page_size=page_size,
        total_rows=table_total,
        total_pages=max(1, math.ceil(table_total / page_size)),
    )

    return DashboardResponse(
        resolved_date=resolved_date.isoformat(),
        collection=collection_name,
        kpis=kpis,
        fee_by_tier=fee_by_tier,
        tier_distribution=tier_distribution,
        fee_by_value_range=fee_by_value_range,
        top_categories_by_change=top_categories_by_change,
        table=table,
        filters_applied={
            "category_level": category_level,
            "category_value": category_value,
            "seller_tier": seller_tier,
            "order_value_range": order_value_range,
            "keyword": keyword,
            "sort_by": sort_by,
            "sort_dir": sort_dir,
        },
    )

# --------------------------------------------------------------------------
# Export endpoint (streams a CSV of the filtered table)
# --------------------------------------------------------------------------
@fixedFeeRouter.get("/export")
async def export_rate_card_data(
    today_date: Optional[str] = Query(
        None, description="YYYY-MM-DD. Selects the collection to export. Defaults to the most recent available date."
    ),
    category_level: Optional[Literal["l1", "l2"]] = Query(None),
    category_value: Optional[str] = Query(None),
    seller_tier: Optional[str] = Query(None),
    order_value_range: Optional[str] = Query(None),
    keyword: Optional[str] = Query(None),
    sort_by: Literal["l1_category", "difference", "fee_charged_today", "fee_charged_yesterday"] = Query("l1_category"),
    sort_dir: Literal["asc", "desc"] = Query("asc"),
):
    """
    Exports the filtered table data as a CSV file.
    Accepts the exact same filter/sort parameters as the main /fixed-fee-comparison endpoint.
    Streams the CSV asynchronously to avoid memory issues with large datasets.
    """
    collection, collection_name, resolved_date = await _resolve_collection(today_date)
    match_stage = _build_match_stage(category_level, category_value, seller_tier, order_value_range, keyword)

    sort_field_map = {
        "l1_category": "l1_category",
        "difference": "difference",
        "fee_charged_today": "fee_charged_today",
        "fee_charged_yesterday": "fee_charged_yesterday",
    }
    sort_field = sort_field_map[sort_by]
    sort_dir_val = 1 if sort_dir == "asc" else -1

    async def csv_generator():
        output = io.StringIO()
        # lineterminator="\n" prevents double-spacing issues in some CSV viewers
        writer = csv.writer(output, lineterminator="\n")
        
        # Define the CSV Headers based on the Rate Card document shape
        headers = [
            "ID", "L1 Category", "L2 Category", "Seller Tier",
            "Order Value Range Today", "Fee Charged Today",
            "Order Value Range Yesterday", "Fee Charged Yesterday",
            "Difference", "Variance"
        ]
        writer.writerow(headers)
        yield "\ufeff" + output.getvalue()
        
        # Stream documents directly from MongoDB
        cursor = collection.find(match_stage).sort(sort_field, sort_dir_val)
        async for doc in cursor:
            output.seek(0)
            output.truncate(0)
            
            # Safely extract nested order value strings
            val_today_orig = doc.get("order_item_value_today", {}).get("original", "") if isinstance(doc.get("order_item_value_today"), dict) else ""
            val_yest_orig = doc.get("order_item_value_yesterday", {}).get("original", "") if isinstance(doc.get("order_item_value_yesterday"), dict) else ""
            
            writer.writerow([
                str(doc.get("_id", "")),
                doc.get("l1_category", ""),
                doc.get("l2_category", ""),
                doc.get("seller_tier", ""),
                val_today_orig,
                doc.get("fee_charged_today", ""),
                val_yest_orig,
                doc.get("fee_charged_yesterday", ""),
                doc.get("difference", ""),
                str(doc.get("variance", "")),
            ])
            yield output.getvalue()

    filename = f"rate_card_export_{resolved_date.isoformat()}.csv"
    
    return StreamingResponse(
        csv_generator(),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )