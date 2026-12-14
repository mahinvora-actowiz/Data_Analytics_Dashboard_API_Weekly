"""
fixed_fee_dashboard.py

Single-file FastAPI router that powers the "Fixed Fee Comparison" dashboard,
computed LIVE at request time from per-day DuckDB files instead of MongoDB.

Raw per-day DuckDB file (written by insert_rate_card_data.py), one per date:
    {RATE_CARD_DUCKDB_PATH}/fixed_fee_{YYYYMMDD}.duckdb
    table "data":
        l1_category           VARCHAR   -- L1 category
        l2_category           VARCHAR   -- L2 category
        "seller tier"         VARCHAR
        "Order Item Value"    VARCHAR   -- e.g. "₹0 - ₹200"
        _lo                   DOUBLE
        _hi                   DOUBLE
        "Fee charged"         DOUBLE
        _uploaded_at           TIMESTAMP

At request time, given ?today_date=2026-08-01&yesterday_date=2026-07-31:
    1. Resolve fixed_fee_20260801.duckdb and fixed_fee_20260731.duckdb on
       disk and verify both exist.
    2. ATTACH both files (read-only) into a single DuckDB connection and
       point the "new_df"/"old_df" views straight at their `data` tables --
       no docs -> DataFrame conversion, no network round trip.
    3. Run the SAME atomic-range-alignment DuckDB SQL your
       compare_fixed_fee.py script used to merge them into one comparison
       DataFrame -- rebuilding "Order Item Value" as an aligned partition
       per (l1_category, l2_category, seller tier) group, looking up each
       file's fee independently per atomic range, same point-in-range ->
       nearest-lower fallback rules (via a DuckDB ASOF JOIN), same Range
       Source tagging.
    4. Compute KPIs / bar charts / donut / top-categories / paginated
       table with DuckDB SQL against that in-memory merged DataFrame.

PERFORMANCE NOTES (why this version is fast):
    - No database server round trip at all: each day's file lives on local
      (or network-share) disk, and DuckDB reads it directly. ATTACH-ing a
      read-only DuckDB file is effectively free -- there's no equivalent of
      Mongo's find()/to_list() network fetch.
    - The fully-built merged comparison DataFrame is cached in-process
      (TTL-based) keyed by (today_file, yesterday_file). A dashboard page
      load typically hits /filters and /fixed-fee-comparison (and
      sometimes /export) back-to-back for the SAME today/yesterday pair --
      without caching, each of those would re-run the full atomic-range
      alignment from scratch. With caching, only the first request per TTL
      window pays that cost.
    - The "nearest lower" fee fallback lookup uses a DuckDB ASOF JOIN
      (sorted merge, ~O(n log n)) instead of a full self-join +
      ROW_NUMBER() window rank (~O(n^2) per key-group).
    - The blocking DuckDB build runs in a worker thread via
      asyncio.to_thread so it doesn't stall the event loop for other
      concurrent requests.
    - An asyncio.Lock per (today_file, yesterday_file) pair prevents a
      "thundering herd" of concurrent requests for the same date pair from
      each independently rebuilding the merged frame.
    - Pass ?refresh=true to any endpoint to force a fresh rebuild from the
      DuckDB files, bypassing the cache (e.g. right after
      insert_rate_card_data.py has written a new day's file).

Nothing is written back to disk -- this is fully computed per request.

Plug into your app:
    from fixed_fee_dashboard import fixedFeeRouter
    app.include_router(fixedFeeRouter)

Env vars:
    RATE_CARD_DUCKDB_PATH   directory containing the per-day .duckdb files,
                            e.g. C:\\rate_card_data\\duckdb  (defaults to ".")

Dependencies:
    pip install duckdb pandas fastapi pydantic
"""

import os
import re
import math
import time
import asyncio
import hashlib
from pathlib import Path
from threading import Lock
from datetime import date, datetime, timedelta
from typing import Optional, List, Literal

import duckdb
import pandas as pd
from fastapi import APIRouter, Query, HTTPException
from pydantic import BaseModel
import csv
import io
from fastapi.responses import StreamingResponse
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()
MONGO_URI = os.getenv("MONGO_URI")
MONGO_DB_NAME = os.getenv("RATE_CARD_DATABASE_NAME")
MONGO_COLLECTION_NAME = "rate_card_etl_jobs"

mongo_client = MongoClient(MONGO_URI)
db = mongo_client[MONGO_DB_NAME]
jobs_collection = db[MONGO_COLLECTION_NAME]

# --------------------------------------------------------------------------
# DuckDB file location
# --------------------------------------------------------------------------
BASE_DUCKDB_PATH = Path(os.getenv("RATE_CARD_DUCKDB_PATH", "."))

RAW_FILE_PREFIX = "fixed_fee"  # raw per-day files: fixed_fee_YYYYMMDD.duckdb
RAW_FILE_RE = re.compile(rf"^{RAW_FILE_PREFIX}_(\d{{4}})(\d{{2}})(\d{{2}})\.duckdb$")

fixedFeeRouter = APIRouter(prefix="/dashboard/fixed-fee", tags=["fixed-fee-dashboard"])

# Raw source columns in the per-day DuckDB "data" table are already named
# l1_category / l2_category, so these are used as-is for grouping, joins,
# and output -- no renaming needed anywhere downstream.
KEY_COLS = ["l1_category", "l2_category", "seller tier"]
PRICE_COL = "Order Item Value"
METRIC_COL = "Fee charged"

# --------------------------------------------------------------------------
# In-process TTL cache for the fully-built merged comparison DataFrame,
# keyed by (today_file_name, yesterday_file_name).
#
# Raw data only changes once/day (insert_rate_card_data.py), so a TTL in
# the 10-20 minute range is safe and avoids repeat DuckDB rebuilds within a
# single dashboard session.
# --------------------------------------------------------------------------
_CACHE_TTL_SECONDS = 900  # 15 minutes

_merged_df_cache: dict = {}
_cache_lock = Lock()

_merge_locks: dict = {}
_merge_locks_guard = Lock()


def _cache_get(cache: dict, key):
    with _cache_lock:
        hit = cache.get(key)
        if hit and (time.time() - hit[0]) < _CACHE_TTL_SECONDS:
            return hit[1]
        return None


def _cache_set(cache: dict, key, value):
    with _cache_lock:
        cache[key] = (time.time(), value)


def _cache_clear_all():
    with _cache_lock:
        _merged_df_cache.clear()


def _get_merge_lock(key) -> asyncio.Lock:
    with _merge_locks_guard:
        lock = _merge_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            _merge_locks[key] = lock
        return lock


# --------------------------------------------------------------------------
# Date <-> file helpers
# --------------------------------------------------------------------------
def _parse_date(value: str, param_name: str) -> date:
    try:
        return datetime.strptime(value, "%Y-%m-%d").date()
    except ValueError:
        raise HTTPException(
            status_code=400,
            detail=f"{param_name} must be in YYYY-MM-DD format, e.g. 2026-08-01",
        )


def _file_name(d: date) -> str:
    return f"{RAW_FILE_PREFIX}_{d.strftime('%Y%m%d')}"


def _file_path(name: str) -> Path:
    return BASE_DUCKDB_PATH / f"{name}.duckdb"


def _list_available_dates() -> List[date]:
    if not BASE_DUCKDB_PATH.exists():
        return []
    dates = []
    for p in BASE_DUCKDB_PATH.glob(f"{RAW_FILE_PREFIX}_*.duckdb"):
        m = RAW_FILE_RE.match(p.name)
        if m:
            dates.append(date(int(m.group(1)), int(m.group(2)), int(m.group(3))))
    return sorted(dates, reverse=True)


def _resolve_dates(today_date: Optional[str], yesterday_date: Optional[str]):
    """
    Resolves the (today, yesterday) date pair and verifies both raw
    DuckDB files exist on disk. Falls back to the most recent available
    date(s) when either param is omitted. Raises 404 with
    `available_dates` in the detail if either resolved file is missing.
    """
    available_dates = _list_available_dates()
    if not available_dates:
        raise HTTPException(
            status_code=404,
            detail={"message": "No fixed fee data found in any DuckDB file.", "available_dates": []},
        )

    t = _parse_date(today_date, "today_date") if today_date else available_dates[0]

    if yesterday_date:
        y = _parse_date(yesterday_date, "yesterday_date")
    else:
        earlier = [d for d in available_dates if d < t]
        y = earlier[0] if earlier else t - timedelta(days=1)

    today_name, yesterday_name = _file_name(t), _file_name(y)
    missing = [n for n in (today_name, yesterday_name) if not _file_path(n).exists()]
    if missing:
        raise HTTPException(
            status_code=404,
            detail={
                "message": f"No data found for selected dates.",
                "available_dates": [d.isoformat() for d in available_dates],
            },
        )
    return t, y, today_name, yesterday_name


# --------------------------------------------------------------------------
# Atomic-range alignment (ported from compare_fixed_fee.py's
# build_comparison -- same logic, with the O(n^2) "nearest lower fee"
# self-join + window-rank replaced by a DuckDB ASOF JOIN, which does the
# same "greatest matching key with lo <= target" lookup via a sorted
# merge instead of a full cross-join per key-group.
#
# Unlike the Mongo version, this does NOT register pandas DataFrames --
# the caller is expected to have already created "new_df" and "old_df"
# views on `con` (pointing at the attached today/yesterday DuckDB files).
# --------------------------------------------------------------------------
def build_comparison(con) -> pd.DataFrame:
    key_sel = ", ".join([f'"{c}"' for c in KEY_COLS])
    key_sel_a = ", ".join([f'a."{c}"' for c in KEY_COLS])
    key_join_af = " AND ".join([f'a."{c}" = f."{c}"' for c in KEY_COLS])
    key_join_am = " AND ".join([f'a."{c}" = m."{c}"' for c in KEY_COLS])

    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW new_numeric AS
        SELECT {key_sel}, "{PRICE_COL}" AS range_label, _lo AS lo, _hi AS hi
        FROM new_df WHERE _lo IS NOT NULL AND _hi IS NOT NULL
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW old_numeric AS
        SELECT {key_sel}, "{PRICE_COL}" AS range_label, _lo AS lo, _hi AS hi
        FROM old_df WHERE _lo IS NOT NULL AND _hi IS NOT NULL
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW new_nonnumeric AS
        SELECT DISTINCT {key_sel}, "{PRICE_COL}" AS range_label
        FROM new_df WHERE _lo IS NULL OR _hi IS NULL
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW old_nonnumeric AS
        SELECT DISTINCT {key_sel}, "{PRICE_COL}" AS range_label
        FROM old_df WHERE _lo IS NULL OR _hi IS NULL
    """)

    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW lo_points AS
        SELECT {key_sel}, lo, 'Today' AS source FROM new_numeric
        UNION ALL
        SELECT {key_sel}, lo, 'Yesterday' AS source FROM old_numeric
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW lo_agg AS
        SELECT {key_sel}, lo,
               COUNT(DISTINCT source) AS n_sources,
               MAX(source) AS one_source
        FROM lo_points
        GROUP BY {key_sel}, lo
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW group_max_hi AS
        SELECT {key_sel}, MAX(hi) AS max_hi
        FROM (
            SELECT {key_sel}, hi FROM new_numeric
            UNION ALL
            SELECT {key_sel}, hi FROM old_numeric
        )
        GROUP BY {key_sel}
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW atomic_edges AS
        SELECT
            {key_sel_a},
            a.lo,
            LEAD(a.lo) OVER (PARTITION BY {key_sel_a} ORDER BY a.lo) AS next_lo,
            CASE WHEN a.n_sources = 2 THEN 'Both'
                 WHEN a.one_source = 'Today' THEN 'Today only'
                 ELSE 'Yesterday only' END AS Range_Source,
            m.max_hi
        FROM lo_agg a
        JOIN group_max_hi m ON {key_join_am}
    """)
    con.execute("""
        CREATE OR REPLACE TEMP VIEW atomic_ranges AS
        SELECT *,
            lo AS _lo,
            CASE WHEN next_lo IS NOT NULL THEN next_lo - 1 ELSE max_hi END AS _hi,
            ROW_NUMBER() OVER () AS _row_id
        FROM atomic_edges
    """)

    def fee_lookup_numeric(df_alias, suffix):
        return f"""
        {suffix}_contained AS (
            SELECT * FROM (
                SELECT a._row_id AS rid, f."{METRIC_COL}" AS fee,
                    ROW_NUMBER() OVER (
                        PARTITION BY a._row_id ORDER BY (f._hi - f._lo)
                    ) AS rn
                FROM atomic_ranges a
                JOIN {df_alias} f ON {key_join_af}
                WHERE f._lo IS NOT NULL AND f._hi IS NOT NULL
                  AND a._lo >= f._lo AND a._lo <= f._hi
            ) t WHERE rn = 1
        ),
        {suffix}_nearest AS (
            -- ASOF JOIN: for each atomic range row, find the matching-key
            -- row in {df_alias} with the greatest _lo that is still
            -- <= a._lo. Sorted merge (O(n log n)) instead of a self-join +
            -- ROW_NUMBER()-by-f._lo-DESC pattern.
            SELECT a._row_id AS rid, f."{METRIC_COL}" AS fee
            FROM atomic_ranges a
            ASOF LEFT JOIN {df_alias} f
                ON {key_join_af} AND f._lo <= a._lo
        )
        """

    today_num_ctes = fee_lookup_numeric("new_df", "tnum")
    yesterday_num_ctes = fee_lookup_numeric("old_df", "ynum")

    sql_numeric = f"""
    WITH {today_num_ctes},
    {yesterday_num_ctes}
    SELECT
        {key_sel_a},
        '₹' || CAST(a._lo AS BIGINT) || ' - ₹' || CAST(a._hi AS BIGINT) AS OrderItemValue,
        a._lo AS sort_lo,
        COALESCE(tc.fee, tn.fee) AS Fee_Today,
        COALESCE(yc.fee, yn.fee) AS Fee_Yesterday,
        a.Range_Source
    FROM atomic_ranges a
    LEFT JOIN tnum_contained tc ON tc.rid = a._row_id
    LEFT JOIN tnum_nearest   tn ON tn.rid = a._row_id
    LEFT JOIN ynum_contained yc ON yc.rid = a._row_id
    LEFT JOIN ynum_nearest   yn ON yn.rid = a._row_id
    """

    nn_join = " AND ".join([f'n."{c}" = o."{c}"' for c in KEY_COLS]) + \
        " AND n.range_label = o.range_label"
    key_sel_coalesce = ", ".join(
        [f'COALESCE(n."{c}", o."{c}") AS "{c}"' for c in KEY_COLS]
    )
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW nonnum_union_raw AS
        SELECT
            {key_sel_coalesce},
            COALESCE(n.range_label, o.range_label) AS range_label,
            CASE WHEN n.range_label IS NOT NULL AND o.range_label IS NOT NULL THEN 'Both'
                 WHEN n.range_label IS NOT NULL THEN 'Today only'
                 ELSE 'Yesterday only' END AS Range_Source
        FROM new_nonnumeric n
        FULL OUTER JOIN old_nonnumeric o
          ON {nn_join}
    """)
    con.execute("""
        CREATE OR REPLACE TEMP VIEW nonnum_union AS
        SELECT *, ROW_NUMBER() OVER () AS _row_id
        FROM nonnum_union_raw
    """)

    def fee_lookup_exact(df_alias, suffix):
        return f"""
        {suffix}_exact AS (
            SELECT a._row_id AS rid, f."{METRIC_COL}" AS fee
            FROM nonnum_union a
            JOIN {df_alias} f ON {key_join_af} AND f."{PRICE_COL}" = a.range_label
        )
        """

    today_nn_ctes = fee_lookup_exact("new_df", "tnn")
    yesterday_nn_ctes = fee_lookup_exact("old_df", "ynn")

    sql_nonnumeric = f"""
    WITH {today_nn_ctes},
    {yesterday_nn_ctes}
    SELECT
        {key_sel_a},
        a.range_label AS OrderItemValue,
        CAST(NULL AS DOUBLE) AS sort_lo,
        te.fee AS Fee_Today,
        ye.fee AS Fee_Yesterday,
        a.Range_Source
    FROM nonnum_union a
    LEFT JOIN tnn_exact te ON te.rid = a._row_id
    LEFT JOIN ynn_exact ye ON ye.rid = a._row_id
    """

    sql = f"""
    SELECT * FROM ({sql_numeric})
    UNION ALL
    SELECT * FROM ({sql_nonnumeric})
    ORDER BY {", ".join([f'"{c}"' for c in KEY_COLS])}, sort_lo NULLS LAST, OrderItemValue
    """
    merged = con.execute(sql).df()

    merged["OrderItemValue_Today"] = merged["OrderItemValue"]
    merged["OrderItemValue_Yesterday"] = merged["OrderItemValue"]
    merged["Difference"] = merged["Fee_Today"] - merged["Fee_Yesterday"]
    merged["Variance"] = merged["Difference"].apply(lambda x: None if pd.isna(x) else (x != 0))

    # KEY_COLS (l1_category, l2_category, seller tier) already come out of
    # the SQL above with the correct final names, so only the non-key
    # computed columns need renaming here.
    rename_map = {
        "OrderItemValue_Today": "Order Item Value_Today (INR)",
        "Fee_Today": "Fee charged_Today (INR)",
        "OrderItemValue_Yesterday": "Order Item Value_Yesterday (INR)",
        "Fee_Yesterday": "Fee charged_Yesterday (INR)",
        "Range_Source": "Range Source",
    }
    merged = merged.rename(columns=rename_map)

    final_cols = [
        "l1_category", "l2_category", "seller tier",
        "Order Item Value_Today (INR)", "Fee charged_Today (INR)",
        "Order Item Value_Yesterday (INR)", "Fee charged_Yesterday (INR)",
        "Difference", "Variance", "Range Source",
    ]
    return merged[final_cols]


# --------------------------------------------------------------------------
# ATTACH today/yesterday DuckDB files and build the merged comparison
# --------------------------------------------------------------------------
def _build_merged_sync(today_path: Path, yesterday_path: Path) -> pd.DataFrame:
    con = duckdb.connect()
    try:
        con.execute(f"ATTACH '{today_path.as_posix()}' AS today_db (READ_ONLY)")
        con.execute(f"ATTACH '{yesterday_path.as_posix()}' AS yesterday_db (READ_ONLY)")
        con.execute("CREATE OR REPLACE TEMP VIEW new_df AS SELECT * FROM today_db.data")
        con.execute("CREATE OR REPLACE TEMP VIEW old_df AS SELECT * FROM yesterday_db.data")
        return build_comparison(con)
    finally:
        con.close()


async def _load_and_merge(today_date: Optional[str], yesterday_date: Optional[str], refresh: bool = False):
    t, y, today_name, yesterday_name = _resolve_dates(today_date, yesterday_date)

    # --- Verify QA status is 'done' for both selected dates ---
    for d in (t, y):
        date_str = d.isoformat()
        job = jobs_collection.find_one({"date_of_file": date_str}, {"qa_status": 1, "_id": 0})
        qa_status = job.get("qa_status") if job else None
        
        if qa_status != "done":
            raise HTTPException(
                status_code=404,
                detail={
                    "message": f"File not found for selected date: {date_str}.",
                    "date": date_str,
                    "qa_status": qa_status or "not_found"
                }
            )
    # ----------------------------------------------------------------

    merge_key = (today_name, yesterday_name)
    merged = None if refresh else _cache_get(_merged_df_cache, merge_key)

    # If we have a cached result, create a fresh connection and register the dataframe
    if merged is not None:
        con = duckdb.connect()
        con.register("merged", merged)
        return merged, con, t, y, today_name, yesterday_name

    # Prevent thundering herd with an asyncio lock per merge_key
    lock = _get_merge_lock(merge_key)
    async with lock:
        # Double-check cache after acquiring the lock
        merged = None if refresh else _cache_get(_merged_df_cache, merge_key)
        if merged is not None:
            con = duckdb.connect()
            con.register("merged", merged)
            return merged, con, t, y, today_name, yesterday_name

        # Build the merged dataframe from scratch
        today_path = _file_path(today_name)
        yesterday_path = _file_path(yesterday_name)
        
        # Run the blocking DuckDB build in a worker thread to avoid blocking the event loop
        merged_df = await asyncio.to_thread(_build_merged_sync, today_path, yesterday_path)
        
        # Cache the result
        _cache_set(_merged_df_cache, merge_key, merged_df)
        
        # Create a fresh connection and register the newly built dataframe for the caller to use
        con = duckdb.connect()
        con.register("merged", merged_df)
        
        return merged_df, con, t, y, today_name, yesterday_name
    
# --------------------------------------------------------------------------
# Response models (unchanged from the Mongo version)
# --------------------------------------------------------------------------
class AvailableDate(BaseModel):
    date: str
    collection: str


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


class ValueRangeTierBreakdown(BaseModel):
    seller_tier: str
    avg_fee_today: float
    avg_fee_yesterday: float
    count: int


class ValueRangeBar(BaseModel):
    order_value_range: str
    count: int
    tiers: List[ValueRangeTierBreakdown]


class TopCategoryChange(BaseModel):
    l1_category: str
    l2_category: Optional[str] = None
    category: str  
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
    today_date: str
    yesterday_date: str
    today_collection: str
    yesterday_collection: str
    kpis: KPIs
    fee_by_tier: List[TierFeeBar]
    tier_distribution: List[TierDistributionSlice]
    fee_by_value_range: List[ValueRangeBar]
    top_categories_by_change: List[TopCategoryChange]
    top_categories_level: Literal["l1", "l2"] = "l1"
    table: TableBlock
    filters_applied: dict


class FilterOptionsResponse(BaseModel):
    today_date: str
    yesterday_date: str
    available_dates: List[AvailableDate]
    l1_categories: List[str]
    l2_categories: List[str]
    seller_tiers: List[str]
    order_value_ranges: List[str]


# --------------------------------------------------------------------------
# Filter WHERE-clause builder (DuckDB SQL)
# --------------------------------------------------------------------------
def _build_where(category_level, category_value, seller_tier, order_value_range, keyword):
    clauses = []
    params: list = []

    if category_value and category_value.lower() != "all":
        field = '"l2_category"' if (category_level or "l1").lower() == "l2" else '"l1_category"'
        clauses.append(f"{field} = ?")
        params.append(category_value)

    if seller_tier and seller_tier.lower() != "all":
        clauses.append('LOWER("seller tier") = LOWER(?)')
        params.append(seller_tier)

    if order_value_range and order_value_range.lower() != "all":
        clauses.append('"Order Item Value_Today (INR)" = ?')
        params.append(order_value_range)

    if keyword:
        clauses.append('("l1_category" ILIKE ? OR "l2_category" ILIKE ?)')
        like = f"%{keyword}%"
        params.extend([like, like])

    where_sql = " AND ".join(clauses) if clauses else "TRUE"
    return where_sql, params


def _round2(v) -> float:
    if v is None or pd.isna(v):
        return 0.0
    return round(float(v), 2)


def _nn(v):
    """None/NaN/pandas.NA/NaT -> None, else the value (JSON-safe)."""
    if v is None or pd.isna(v):
        return None
    if hasattr(v, "item"):
        return v.item()
    return v


def _row_id(l1, l2, tier, order_range) -> str:
    raw = "|".join(str(x) for x in (l1, l2, tier, order_range))
    return hashlib.md5(raw.encode("utf-8")).hexdigest()


def _clean_sorted(values, numeric_sort=False):
    cleaned = [v for v in values if v not in (None, "")]
    if numeric_sort:
        def _key(s):
            m = re.search(r"\d+", str(s).replace(",", ""))
            return int(m.group()) if m else 0
        return sorted(cleaned, key=_key)
    return sorted(cleaned, key=lambda s: str(s).lower())


# --------------------------------------------------------------------------
# /filters
# --------------------------------------------------------------------------
@fixedFeeRouter.get("/filters", response_model=FilterOptionsResponse)
async def get_filter_options(
    today_date: Optional[str] = Query(None, description="YYYY-MM-DD. Defaults to the most recent available date."),
    yesterday_date: Optional[str] = Query(None, description="YYYY-MM-DD. Defaults to the day before today_date."),
    category_level: Optional[Literal["l1", "l2"]] = Query(None),
    category_value: Optional[str] = Query(None),
    refresh: bool = Query(False, description="Bypass the in-process cache and rebuild from the DuckDB files."),
):
    merged, con, t, y, today_name, yesterday_name = await _load_and_merge(today_date, yesterday_date, refresh=refresh)

    all_dates = _list_available_dates()
    available_dates = [AvailableDate(date=d.isoformat(), collection=_file_name(d)) for d in all_dates]

    where_sql, params = _build_where(category_level, category_value, None, None, None)

    l1 = con.execute('SELECT DISTINCT "l1_category" FROM merged').fetchdf()["l1_category"].tolist()
    l2_level = category_level if category_level != "l2" else None
    l2_value = category_value if category_level != "l2" else None
    
    where_sql_l2, params_l2 = _build_where(l2_level, l2_value, None, None, None)
    l2 = con.execute(f'SELECT DISTINCT "l2_category" FROM merged WHERE {where_sql_l2}', params_l2).fetchdf()["l2_category"].tolist()
    # ---------------------------

    # Seller Tiers & Order Value Ranges (Unchanged - they should still filter by the selected L2)
    tiers = con.execute(f'SELECT DISTINCT "seller tier" FROM merged WHERE {where_sql}', params).fetchdf()["seller tier"].tolist()
    ranges = con.execute(
        f'SELECT DISTINCT "Order Item Value_Today (INR)" FROM merged WHERE {where_sql}', params
    ).fetchdf()["Order Item Value_Today (INR)"].tolist()

    con.close()

    return FilterOptionsResponse(
        today_date=t.isoformat(),
        yesterday_date=y.isoformat(),
        available_dates=available_dates,
        l1_categories=_clean_sorted(l1),
        l2_categories=_clean_sorted(l2),
        seller_tiers=_clean_sorted(tiers),
        order_value_ranges=_clean_sorted(ranges, numeric_sort=True),
    )


# --------------------------------------------------------------------------
# THE combined dashboard endpoint
# --------------------------------------------------------------------------
@fixedFeeRouter.get("/fixed-fee-comparison", response_model=DashboardResponse)
async def get_fixed_fee_dashboard(
    today_date: Optional[str] = Query(None, description="YYYY-MM-DD. Defaults to the most recent available date."),
    yesterday_date: Optional[str] = Query(None, description="YYYY-MM-DD. Defaults to the day before today_date."),
    category_level: Optional[Literal["l1", "l2"]] = Query(None),
    category_value: Optional[str] = Query(None, description="Exact category value, or 'all'"),
    seller_tier: Optional[str] = Query(None, description="wood | bronze | silver | gold | platinum | all"),
    order_value_range: Optional[str] = Query(None, description="Exact bucket string, or 'all'"),
    keyword: Optional[str] = Query(None),
    sort_by: Literal["l1_category", "l2_category", "difference", "fee_charged_today", "fee_charged_yesterday"] = Query("l1_category"),
    sort_dir: Literal["asc", "desc"] = Query("asc"),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
    refresh: bool = Query(False, description="Bypass the in-process cache and rebuild from the DuckDB files."),
):
    merged, con, t, y, today_name, yesterday_name = await _load_and_merge(today_date, yesterday_date, refresh=refresh)

    where_sql, params = _build_where(category_level, category_value, seller_tier, order_value_range, keyword)

    total_records = con.execute("SELECT COUNT(*) FROM merged").fetchone()[0]

    summary = con.execute(f"""
        SELECT COUNT(*) AS count,
               AVG("Fee charged_Today (INR)") AS avg_fee_today,
               AVG("Fee charged_Yesterday (INR)") AS avg_fee_yesterday,
               AVG(Difference) AS avg_change,
               SUM(CASE WHEN Difference > 0 THEN 1 ELSE 0 END) AS rows_with_increase
        FROM merged WHERE {where_sql}
    """, params).fetchdf().iloc[0]

    filtered_count = int(_nn(summary["count"]) or 0)
    rows_with_increase = int(_nn(summary["rows_with_increase"]) or 0)
    pct_increase = (rows_with_increase / filtered_count * 100) if filtered_count else 0.0

    count_level = '"l2_category"' if (category_level or "l1").lower() == "l2" else '"l1_category"'
    categories_with_increase = con.execute(
        f'SELECT COUNT(DISTINCT {count_level}) FROM merged WHERE {where_sql} AND Difference > 0', params
    ).fetchone()[0]

    kpis = KPIs(
        filtered_records=filtered_count,
        total_records=int(total_records),
        avg_fee_today=_round2(summary["avg_fee_today"]),
        avg_fee_yesterday=_round2(summary["avg_fee_yesterday"]),
        avg_change=_round2(summary["avg_change"]),
        rows_with_fee_increase=rows_with_increase,
        rows_with_fee_increase_pct=_round2(pct_increase),
        categories_with_increase=int(categories_with_increase or 0),
    )

    tier_df = con.execute(f"""
        SELECT "seller tier" AS seller_tier,
               AVG("Fee charged_Today (INR)") AS avg_fee_today,
               AVG("Fee charged_Yesterday (INR)") AS avg_fee_yesterday,
               COUNT(*) AS count
        FROM merged WHERE {where_sql}
        GROUP BY "seller tier" ORDER BY "seller tier"
    """, params).fetchdf()
    fee_by_tier = [
        TierFeeBar(
            seller_tier=_nn(row["seller_tier"]) or "unknown",
            avg_fee_today=_round2(row["avg_fee_today"]),
            avg_fee_yesterday=_round2(row["avg_fee_yesterday"]),
            count=int(row["count"]),
        )
        for _, row in tier_df.iterrows()
    ]
    dist_df = con.execute(f"""
        SELECT "seller tier" AS seller_tier, COUNT(*) AS count
        FROM merged WHERE {where_sql}
        GROUP BY "seller tier" ORDER BY count DESC
    """, params).fetchdf()
    tier_distribution = [
        TierDistributionSlice(seller_tier=_nn(row["seller_tier"]) or "unknown", count=int(row["count"]))
        for _, row in dist_df.iterrows()
    ]

    range_tier_df = con.execute(f"""
        SELECT "Order Item Value_Today (INR)" AS range_label,
               "seller tier" AS seller_tier,
               AVG("Fee charged_Today (INR)") AS avg_fee_today,
               AVG("Fee charged_Yesterday (INR)") AS avg_fee_yesterday,
               COUNT(*) AS count
        FROM merged WHERE {where_sql}
        GROUP BY "Order Item Value_Today (INR)", "seller tier"
        ORDER BY "Order Item Value_Today (INR)"
    """, params).fetchdf()
    by_range: dict = {}
    for _, row in range_tier_df.iterrows():
        key = _nn(row["range_label"]) or "unknown"
        by_range.setdefault(key, {"count": 0, "tiers": []})
        by_range[key]["count"] += int(row["count"])
        by_range[key]["tiers"].append(
            ValueRangeTierBreakdown(
                seller_tier=_nn(row["seller_tier"]) or "unknown",
                avg_fee_today=_round2(row["avg_fee_today"]),
                avg_fee_yesterday=_round2(row["avg_fee_yesterday"]),
                count=int(row["count"]),
            )
        )
    fee_by_value_range = [
        ValueRangeBar(
            order_value_range=k,
            count=v["count"],
            tiers=sorted(v["tiers"], key=lambda t: t.seller_tier),
        )
        for k, v in by_range.items()
    ]

    # --- Top categories: honour the selected category level ---
    top_level = (category_level or "l1").lower()
    if top_level == "l2":
        top_select = '"l1_category" AS l1_category, "l2_category" AS l2_category'
        top_group  = '"l1_category", "l2_category"'
    else:
        top_select = '"l1_category" AS l1_category, CAST(NULL AS VARCHAR) AS l2_category'
        top_group  = '"l1_category"'

    top_df = con.execute(f"""
        SELECT {top_select}, AVG(Difference) AS avg_change, COUNT(*) AS count
        FROM merged WHERE {where_sql}
        GROUP BY {top_group}
        ORDER BY avg_change DESC LIMIT 10
    """, params).fetchdf()
    top_categories_by_change = [
        TopCategoryChange(
            l1_category=_nn(row["l1_category"]) or "unknown",
            l2_category=_nn(row["l2_category"]),
            category=(_nn(row["l2_category"]) or _nn(row["l1_category"])) or "unknown",
            avg_change=_round2(row["avg_change"]),
            count=int(row["count"]),
        )
        for _, row in top_df.iterrows()
    ]

    sort_col_map = {
        "l1_category": '"l1_category"',
        "l2_category": '"l2_category"',
        "difference": "Difference",
        "fee_charged_today": '"Fee charged_Today (INR)"',
        "fee_charged_yesterday": '"Fee charged_Yesterday (INR)"',
    }
    sort_col = sort_col_map[sort_by]
    order_kw = "ASC" if sort_dir == "asc" else "DESC"
    offset = (page - 1) * page_size

    table_total = con.execute(f"SELECT COUNT(*) FROM merged WHERE {where_sql}", params).fetchone()[0]
    table_df = con.execute(f"""
        SELECT "l1_category" AS l1_category,
               "l2_category" AS l2_category,
               "seller tier" AS seller_tier,
               "Order Item Value_Today (INR)" AS order_value_range,
               "Fee charged_Today (INR)" AS fee_today,
               "Fee charged_Yesterday (INR)" AS fee_yesterday,
               Difference AS difference
        FROM merged WHERE {where_sql}
        ORDER BY {sort_col} {order_kw} NULLS LAST
        LIMIT {page_size} OFFSET {offset}
    """, params).fetchdf()

    table_rows = [
        TableRow(
            id=_row_id(
                _nn(row["l1_category"]) or "",
                _nn(row["l2_category"]),
                _nn(row["seller_tier"]),
                _nn(row["order_value_range"])
            ),
            l1_category=_nn(row["l1_category"]) or "",
            l2_category=_nn(row["l2_category"]),
            seller_tier=_nn(row["seller_tier"]),
            order_value_range=_nn(row["order_value_range"]),
            fee_today=_nn(row["fee_today"]),
            fee_yesterday=_nn(row["fee_yesterday"]),
            difference=_nn(row["difference"]),
        )
        for _, row in table_df.iterrows()
    ]

    con.close()

    table = TableBlock(
        rows=table_rows,
        page=page,
        page_size=page_size,
        total_rows=int(table_total),
        total_pages=max(1, math.ceil(table_total / page_size)) if table_total else 1,
    )

    return DashboardResponse(
        today_date=t.isoformat(),
        yesterday_date=y.isoformat(),
        today_collection=today_name,
        yesterday_collection=yesterday_name,
        kpis=kpis,
        fee_by_tier=fee_by_tier,
        tier_distribution=tier_distribution,
        fee_by_value_range=fee_by_value_range,
        top_categories_by_change=top_categories_by_change,
        top_categories_level=top_level,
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
# /export
# --------------------------------------------------------------------------
@fixedFeeRouter.get("/export")
async def export_fixed_fee_data(
    today_date: Optional[str] = Query(None),
    yesterday_date: Optional[str] = Query(None),
    category_level: Optional[Literal["l1", "l2"]] = Query(None),
    category_value: Optional[str] = Query(None),
    seller_tier: Optional[str] = Query(None),
    order_value_range: Optional[str] = Query(None),
    keyword: Optional[str] = Query(None),
    sort_by: Literal["l1_category", "l2_category", "difference", "fee_charged_today", "fee_charged_yesterday"] = Query("l1_category"),
    sort_dir: Literal["asc", "desc"] = Query("asc"),
    refresh: bool = Query(False, description="Bypass the in-process cache and rebuild from the DuckDB files."),
):
    merged, con, t, y, today_name, yesterday_name = await _load_and_merge(today_date, yesterday_date, refresh=refresh)
    where_sql, params = _build_where(category_level, category_value, seller_tier, order_value_range, keyword)

    sort_col_map = {
        "l1_category": '"l1_category"',
        "l2_category": '"l2_category"',
        "difference": "Difference",
        "fee_charged_today": '"Fee charged_Today (INR)"',
        "fee_charged_yesterday": '"Fee charged_Yesterday (INR)"',
    }
    sort_col = sort_col_map[sort_by]
    order_kw = "ASC" if sort_dir == "asc" else "DESC"

    df = con.execute(f"""
        SELECT "l1_category" AS l1_category, "l2_category" AS l2_category, "seller tier" AS seller_tier,
               "Order Item Value_Today (INR)" AS order_value_today,
               "Fee charged_Today (INR)" AS fee_today,
               "Order Item Value_Yesterday (INR)" AS order_value_yesterday,
               "Fee charged_Yesterday (INR)" AS fee_yesterday,
               Difference AS difference, Variance AS variance
        FROM merged WHERE {where_sql}
        ORDER BY {sort_col} {order_kw} NULLS LAST
    """, params).fetchdf()

    con.close()

    def csv_generator():
        output = io.StringIO()
        writer = csv.writer(output, lineterminator="\n")
        headers = [
            "L1 Category", "L2 Category", "Seller Tier",
            "Order Value Range Today", "Fee Charged Today",
            "Order Value Range Yesterday", "Fee Charged Yesterday",
            "Difference", "Variance",
        ]
        writer.writerow(headers)
        yield "\ufeff" + output.getvalue()

        for _, row in df.iterrows():
            output.seek(0)
            output.truncate(0)
            writer.writerow([
                _nn(row["l1_category"]), _nn(row["l2_category"]), _nn(row["seller_tier"]),
                _nn(row["order_value_today"]), _nn(row["fee_today"]),
                _nn(row["order_value_yesterday"]), _nn(row["fee_yesterday"]),
                _nn(row["difference"]), _nn(row["variance"]),
            ])
            yield output.getvalue()

    filename = f"fixed_fee_export_{t.isoformat()}_{y.isoformat()}.csv"
    return StreamingResponse(
        csv_generator(),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"},
    )


# --------------------------------------------------------------------------
# /cache/clear -- manual escape hatch if you'd rather not pass ?refresh=true
# on every call after a new day's DuckDB file lands.
# --------------------------------------------------------------------------
@fixedFeeRouter.post("/cache/clear")
async def clear_cache():
    _cache_clear_all()
    return {"status": "cleared"}