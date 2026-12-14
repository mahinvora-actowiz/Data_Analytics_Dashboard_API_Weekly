"""
reverse_shipping_fee_dashboard.py

Single-file FastAPI router that powers the "Reverse Shipping Fee
Comparison" dashboard, computed LIVE at request time from per-day DuckDB
files instead of MongoDB.
"""

import os
import re
import math
import time
import asyncio
import hashlib
from pathlib import Path
from datetime import date, datetime, timedelta
from typing import Optional, Literal

import duckdb
import numpy as np
import pandas as pd
from fastapi import APIRouter, Query, HTTPException
import csv
import io
from fastapi.responses import StreamingResponse
from pymongo import MongoClient
from dotenv import load_dotenv

# --------------------------------------------------------------------------
# MongoDB Setup for QA Status Check
# --------------------------------------------------------------------------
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

RAW_FILE_PREFIX = "reverse_shipping_fee"
RAW_FILE_RE = re.compile(rf"^{RAW_FILE_PREFIX}_(\d{{4}})(\d{{2}})(\d{{2}})\.duckdb$")

reverseShippingFeeRouter = APIRouter(prefix="/dashboard/reverse-shipping-fee", tags=["reverse-shipping-fee-dashboard"])

KEY_COLS = ["l1_category", "l2_category", "Weight slabs", "Weight"]
PRICE_COL = "Price"
METRIC_COLS = ["Local", "Zonal", "National"]

# --------------------------------------------------------------------------
# Caching
# --------------------------------------------------------------------------
CACHE_TTL_SECONDS = int(os.getenv("DASHBOARD_CACHE_TTL_SECONDS", "1800"))

_merged_cache: dict = {}
_merged_locks: dict = {}


def _get_lock(store: dict, key) -> asyncio.Lock:
    lock = store.get(key)
    if lock is None:
        lock = asyncio.Lock()
        store[key] = lock
    return lock


def _cache_fresh(entry, ttl: int = CACHE_TTL_SECONDS) -> bool:
    return entry is not None and (time.monotonic() - entry[0]) < ttl


@reverseShippingFeeRouter.post("/cache/clear")
async def clear_cache():
    merged_count = len(_merged_cache)
    _merged_cache.clear()
    return {"status": "cache cleared", "merged_entries_cleared": merged_count}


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


def _list_available_dates() -> list:
    if not BASE_DUCKDB_PATH.exists():
        return []
    dates = []
    for p in BASE_DUCKDB_PATH.glob(f"{RAW_FILE_PREFIX}_*.duckdb"):
        m = RAW_FILE_RE.match(p.name)
        if m:
            dates.append(date(int(m.group(1)), int(m.group(2)), int(m.group(3))))
    return sorted(dates, reverse=True)


def _resolve_dates(today_date: Optional[str], yesterday_date: Optional[str]):
    available_dates = _list_available_dates()
    if not available_dates:
        raise HTTPException(
            status_code=404,
            detail={"message": "No reverse shipping fee data found in any DuckDB file.", "available_dates": []},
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
# Atomic-range alignment
# --------------------------------------------------------------------------
def build_comparison(con) -> pd.DataFrame:
    key_sel = ", ".join([f'"{c}"' for c in KEY_COLS])
    key_sel_a = ", ".join([f'a."{c}"' for c in KEY_COLS])
    key_join_af = " AND ".join([f'a."{c}" = f."{c}"' for c in KEY_COLS])
    key_join_am = " AND ".join([f'a."{c}" = m."{c}"' for c in KEY_COLS])

    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW new_numeric AS
        SELECT {key_sel}, "{PRICE_COL}" AS range_label, _lo AS lo, _hi AS hi,
               {", ".join([f'"{m}"' for m in METRIC_COLS])}
        FROM new_df WHERE _lo IS NOT NULL AND _hi IS NOT NULL
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW old_numeric AS
        SELECT {key_sel}, "{PRICE_COL}" AS range_label, _lo AS lo, _hi AS hi,
               {", ".join([f'"{m}"' for m in METRIC_COLS])}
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
        metric_select = ", ".join([f'f."{m}" AS {m.lower()}' for m in METRIC_COLS])
        return f"""
        {suffix}_contained AS (
            SELECT * FROM (
                SELECT a._row_id AS rid, {metric_select},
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
            SELECT * FROM (
                SELECT a._row_id AS rid, {metric_select},
                    ROW_NUMBER() OVER (
                        PARTITION BY a._row_id ORDER BY f._lo DESC
                    ) AS rn
                FROM atomic_ranges a
                JOIN {df_alias} f ON {key_join_af}
                WHERE f._lo IS NOT NULL AND f._lo <= a._lo
            ) t WHERE rn = 1
        )
        """

    today_num_ctes = fee_lookup_numeric("new_df", "tnum")
    yesterday_num_ctes = fee_lookup_numeric("old_df", "ynum")

    metric_coalesce_today = ", ".join(
        [f'COALESCE(tc.{m.lower()}, tn.{m.lower()}) AS {m}_Today' for m in METRIC_COLS]
    )
    metric_coalesce_yesterday = ", ".join(
        [f'COALESCE(yc.{m.lower()}, yn.{m.lower()}) AS {m}_Yesterday' for m in METRIC_COLS]
    )

    sql_numeric = f"""
    WITH {today_num_ctes},
    {yesterday_num_ctes}
    SELECT
        {key_sel_a},
        '₹' || CAST(a._lo AS BIGINT) || ' - ₹' || CAST(a._hi AS BIGINT) AS PriceValue,
        a._lo AS sort_lo,
        {metric_coalesce_today},
        {metric_coalesce_yesterday},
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
        metric_select = ", ".join([f'f."{m}" AS {m.lower()}' for m in METRIC_COLS])
        return f"""
        {suffix}_exact AS (
            SELECT a._row_id AS rid, {metric_select}
            FROM nonnum_union a
            JOIN {df_alias} f ON {key_join_af} AND f."{PRICE_COL}" = a.range_label
        )
        """

    today_nn_ctes = fee_lookup_exact("new_df", "tnn")
    yesterday_nn_ctes = fee_lookup_exact("old_df", "ynn")

    metric_today_nn = ", ".join([f'te.{m.lower()} AS {m}_Today' for m in METRIC_COLS])
    metric_yesterday_nn = ", ".join([f'ye.{m.lower()} AS {m}_Yesterday' for m in METRIC_COLS])

    sql_nonnumeric = f"""
    WITH {today_nn_ctes},
    {yesterday_nn_ctes}
    SELECT
        {key_sel_a},
        a.range_label AS PriceValue,
        CAST(NULL AS DOUBLE) AS sort_lo,
        {metric_today_nn},
        {metric_yesterday_nn},
        a.Range_Source
    FROM nonnum_union a
    LEFT JOIN tnn_exact te ON te.rid = a._row_id
    LEFT JOIN ynn_exact ye ON ye.rid = a._row_id
    """

    sql = f"""
    SELECT * FROM ({sql_numeric})
    UNION ALL
    SELECT * FROM ({sql_nonnumeric})
    ORDER BY {", ".join([f'"{c}"' for c in KEY_COLS])}, sort_lo NULLS LAST, PriceValue
    """
    merged = con.execute(sql).df()

    merged["PriceValue_Today"] = merged["PriceValue"]
    merged["PriceValue_Yesterday"] = merged["PriceValue"]

    for m in METRIC_COLS:
        merged[f"{m} Difference"] = merged[f"{m}_Today"] - merged[f"{m}_Yesterday"]

    diff_cols = [f"{m} Difference" for m in METRIC_COLS]
    diff_matrix = merged[diff_cols]
    not_na = diff_matrix.notna()
    changed = not_na & (diff_matrix != 0)
    has_any_value = not_na.any(axis=1)
    variance = pd.array(
        np.where(has_any_value, changed.any(axis=1), np.array(None, dtype=object)),
        dtype="object",
    )
    merged["Variance"] = variance

    rename_map = {
        "PriceValue_Today": "Price_Today (INR)",
        "PriceValue_Yesterday": "Price_Yesterday (INR)",
        "Local_Today": "Local_Today (INR)",
        "Zonal_Today": "Zonal_Today (INR)",
        "National_Today": "National_Today (INR)",
        "Local_Yesterday": "Local_Yesterday (INR)",
        "Zonal_Yesterday": "Zonal_Yesterday (INR)",
        "National_Yesterday": "National_Yesterday (INR)",
        "Range_Source": "Range Source",
    }
    merged = merged.rename(columns=rename_map)

    final_cols = [
        "l1_category", "l2_category", "Weight slabs", "Weight",
        "Price_Today (INR)", "Local_Today (INR)", "Zonal_Today (INR)", "National_Today (INR)",
        "Price_Yesterday (INR)", "Local_Yesterday (INR)", "Zonal_Yesterday (INR)", "National_Yesterday (INR)",
        "Local Difference", "Zonal Difference", "National Difference",
        "Variance", "Range Source",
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


async def _build_merged_cached(today_name: str, yesterday_name: str) -> pd.DataFrame:
    cache_key = (today_name, yesterday_name)
    entry = _merged_cache.get(cache_key)
    if _cache_fresh(entry):
        return entry[1]

    lock = _get_lock(_merged_locks, cache_key)
    async with lock:
        entry = _merged_cache.get(cache_key)
        if _cache_fresh(entry):
            return entry[1]

        today_path, yesterday_path = _file_path(today_name), _file_path(yesterday_name)
        merged = await asyncio.to_thread(_build_merged_sync, today_path, yesterday_path)

        _merged_cache[cache_key] = (time.monotonic(), merged)
        return merged


async def _load_and_merge(today_date: Optional[str], yesterday_date: Optional[str]):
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

    merged = await _build_merged_cached(today_name, yesterday_name)
    con = duckdb.connect()
    con.register("merged", merged)
    return merged, con, t, y, today_name, yesterday_name


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def _build_where(category_level, category_value, weight_slab, weight, price_range, keyword):
    clauses = []
    params: list = []

    if category_value and category_value.lower() != "all":
        field = '"l2_category"' if (category_level or "l1").lower() == "l2" else '"l1_category"'
        clauses.append(f"{field} = ?")
        params.append(category_value)

    if weight_slab and weight_slab.lower() != "all":
        clauses.append('"Weight slabs" = ?')
        params.append(weight_slab)

    if weight and weight.lower() != "all":
        clauses.append('LOWER("Weight") = LOWER(?)')
        params.append(weight)

    if price_range and price_range.lower() != "all":
        clauses.append('"Price_Today (INR)" = ?')
        params.append(price_range)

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


def _row_id(l1, l2, weight_slab, weight, price_range) -> str:
    raw = "|".join(str(x) for x in (l1, l2, weight_slab, weight, price_range))
    return hashlib.md5(raw.encode("utf-8")).hexdigest()


def _clean_sorted(values, numeric_sort=False):
    cleaned = [v for v in values if v not in (None, "")]
    if numeric_sort:
        def _key(s):
            m = re.search(r"\d+(\.\d+)?", str(s).replace(",", ""))
            return float(m.group()) if m else 0.0
        return sorted(cleaned, key=_key)
    return sorted(cleaned, key=lambda s: str(s).lower())


# --------------------------------------------------------------------------
# /filters
# --------------------------------------------------------------------------
@reverseShippingFeeRouter.get("/filters")
async def get_filter_options(
    today_date: Optional[str] = Query(None, description="YYYY-MM-DD. Defaults to the most recent available date."),
    yesterday_date: Optional[str] = Query(None, description="YYYY-MM-DD. Defaults to the day before today_date."),
    category_level: Optional[Literal["l1", "l2"]] = Query(None),
    category_value: Optional[str] = Query(None),
):
    merged, con, t, y, today_name, yesterday_name = await _load_and_merge(today_date, yesterday_date)

    all_dates = _list_available_dates()
    
    where_sql, params = _build_where(category_level, category_value, None, None, None, None)

    l1 = con.execute('SELECT DISTINCT "l1_category" FROM merged').fetchdf()["l1_category"].tolist()
    l2 = con.execute(f'SELECT DISTINCT "l2_category" FROM merged WHERE {where_sql}', params).fetchdf()["l2_category"].tolist()
    weight_slabs = con.execute(f'SELECT DISTINCT "Weight slabs" FROM merged WHERE {where_sql}', params).fetchdf()["Weight slabs"].tolist()
    weights = con.execute(f'SELECT DISTINCT "Weight" FROM merged WHERE {where_sql}', params).fetchdf()["Weight"].tolist()
    price_ranges = con.execute(
        f'SELECT DISTINCT "Price_Today (INR)" FROM merged WHERE {where_sql}', params
    ).fetchdf()["Price_Today (INR)"].tolist()

    con.close()

    return {
        "today_date": t.isoformat(),
        "yesterday_date": y.isoformat(),
        "available_dates": [{"date": d.isoformat(), "collection": _file_name(d)} for d in all_dates],
        "l1_categories": _clean_sorted(l1),
        "l2_categories": _clean_sorted(l2),
        "weight_slabs": _clean_sorted(weight_slabs, numeric_sort=True),
        "weights": _clean_sorted(weights),
        "price_ranges": _clean_sorted(price_ranges, numeric_sort=True),
    }


# --------------------------------------------------------------------------
# THE combined dashboard endpoint
# --------------------------------------------------------------------------
@reverseShippingFeeRouter.get("/comparison")
async def get_reverse_shipping_fee_dashboard(
    today_date: Optional[str] = Query(None, description="YYYY-MM-DD. Defaults to the most recent available date."),
    yesterday_date: Optional[str] = Query(None, description="YYYY-MM-DD. Defaults to the day before today_date."),
    category_level: Optional[Literal["l1", "l2"]] = Query(None),
    category_value: Optional[str] = Query(None, description="Exact category value, or 'all'"),
    weight_slab: Optional[str] = Query(None, description="Exact weight slab, e.g. '0.5kg - 1kg', or 'all'"),
    weight: Optional[str] = Query(None, description="Exact weight label, e.g. 'For 0.5kg' / 'Every +0.5kg', or 'all'"),
    price_range: Optional[str] = Query(None, description="Exact price bucket string, or 'all'"),
    keyword: Optional[str] = Query(None),
    sort_by: Literal[
        "l1_category", "l2_category",
        "local_difference", "zonal_difference", "national_difference",
        "local_fee_today", "zonal_fee_today", "national_fee_today",
        "local_fee_yesterday", "zonal_fee_yesterday", "national_fee_yesterday",
    ] = Query("l1_category"),
    sort_dir: Literal["asc", "desc"] = Query("asc"),
    page: int = Query(1, ge=1),
    page_size: int = Query(50, ge=1, le=500),
):
    merged, con, t, y, today_name, yesterday_name = await _load_and_merge(today_date, yesterday_date)

    where_sql, params = _build_where(category_level, category_value, weight_slab, weight, price_range, keyword)

    total_records = con.execute("SELECT COUNT(*) FROM merged").fetchone()[0]

    summary = con.execute(f"""
        SELECT COUNT(*) AS count,
               AVG("Local_Today (INR)") AS avg_local_fee_today, AVG("Local_Yesterday (INR)") AS avg_local_fee_yesterday,
               AVG("Local Difference") AS avg_local_change,
               AVG("Zonal_Today (INR)") AS avg_zonal_fee_today, AVG("Zonal_Yesterday (INR)") AS avg_zonal_fee_yesterday,
               AVG("Zonal Difference") AS avg_zonal_change,
               AVG("National_Today (INR)") AS avg_national_fee_today, AVG("National_Yesterday (INR)") AS avg_national_fee_yesterday,
               AVG("National Difference") AS avg_national_change,
               SUM(CASE WHEN Variance THEN 1 ELSE 0 END) AS rows_with_variance
        FROM merged WHERE {where_sql}
    """, params).fetchdf().iloc[0]

    filtered_count = int(summary["count"]) if not pd.isna(summary["count"]) else 0
    rows_with_variance = int(summary["rows_with_variance"]) if not pd.isna(summary["rows_with_variance"]) else 0
    pct_variance = (rows_with_variance / filtered_count * 100) if filtered_count else 0.0

    categories_with_increase = con.execute(f"""
        SELECT COUNT(DISTINCT "l1_category") FROM merged WHERE {where_sql}
        AND ("Local Difference" > 0 OR "Zonal Difference" > 0 OR "National Difference" > 0)
    """, params).fetchone()[0]

    kpis = {
        "filtered_records": filtered_count,
        "total_records": int(total_records),
        "avg_local_fee_today": _round2(summary["avg_local_fee_today"]),
        "avg_local_fee_yesterday": _round2(summary["avg_local_fee_yesterday"]),
        "avg_local_change": _round2(summary["avg_local_change"]),
        "avg_zonal_fee_today": _round2(summary["avg_zonal_fee_today"]),
        "avg_zonal_fee_yesterday": _round2(summary["avg_zonal_fee_yesterday"]),
        "avg_zonal_change": _round2(summary["avg_zonal_change"]),
        "avg_national_fee_today": _round2(summary["avg_national_fee_today"]),
        "avg_national_fee_yesterday": _round2(summary["avg_national_fee_yesterday"]),
        "avg_national_change": _round2(summary["avg_national_change"]),
        "rows_with_variance": rows_with_variance,
        "rows_with_variance_pct": _round2(pct_variance),
        "categories_with_increase": int(categories_with_increase or 0),
    }

    slab_df = con.execute(f"""
        SELECT "Weight slabs" AS weight_slab,
               AVG("Local_Today (INR)") AS avg_local_fee_today, AVG("Local_Yesterday (INR)") AS avg_local_fee_yesterday,
               AVG("Zonal_Today (INR)") AS avg_zonal_fee_today, AVG("Zonal_Yesterday (INR)") AS avg_zonal_fee_yesterday,
               AVG("National_Today (INR)") AS avg_national_fee_today, AVG("National_Yesterday (INR)") AS avg_national_fee_yesterday,
               COUNT(*) AS count
        FROM merged WHERE {where_sql}
        GROUP BY "Weight slabs" ORDER BY "Weight slabs"
    """, params).fetchdf()
    
    fee_by_weight_slab = [
        {
            "weight_slab": row["weight_slab"] or "unknown",
            "avg_local_fee_today": _round2(row["avg_local_fee_today"]),
            "avg_local_fee_yesterday": _round2(row["avg_local_fee_yesterday"]),
            "avg_zonal_fee_today": _round2(row["avg_zonal_fee_today"]),
            "avg_zonal_fee_yesterday": _round2(row["avg_zonal_fee_yesterday"]),
            "avg_national_fee_today": _round2(row["avg_national_fee_today"]),
            "avg_national_fee_yesterday": _round2(row["avg_national_fee_yesterday"]),
            "count": int(row["count"]),
        }
        for _, row in slab_df.iterrows()
    ]

    dist_df = con.execute(f"""
        SELECT "Weight slabs" AS weight_slab, COUNT(*) AS count
        FROM merged WHERE {where_sql}
        GROUP BY "Weight slabs" ORDER BY count DESC
    """, params).fetchdf()
    
    weight_slab_distribution = [
        {"weight_slab": row["weight_slab"] or "unknown", "count": int(row["count"])}
        for _, row in dist_df.iterrows()
    ]

    price_df = con.execute(f"""
        SELECT "Price_Today (INR)" AS price_range,
               AVG("Local_Today (INR)") AS avg_local_fee_today, AVG("Local_Yesterday (INR)") AS avg_local_fee_yesterday,
               AVG("Zonal_Today (INR)") AS avg_zonal_fee_today, AVG("Zonal_Yesterday (INR)") AS avg_zonal_fee_yesterday,
               AVG("National_Today (INR)") AS avg_national_fee_today, AVG("National_Yesterday (INR)") AS avg_national_fee_yesterday,
               COUNT(*) AS count
        FROM merged WHERE {where_sql}
        GROUP BY "Price_Today (INR)" ORDER BY "Price_Today (INR)"
    """, params).fetchdf()
    
    fee_by_price_range = [
        {
            "price_range": row["price_range"] or "unknown",
            "avg_local_fee_today": _round2(row["avg_local_fee_today"]),
            "avg_local_fee_yesterday": _round2(row["avg_local_fee_yesterday"]),
            "avg_zonal_fee_today": _round2(row["avg_zonal_fee_today"]),
            "avg_zonal_fee_yesterday": _round2(row["avg_zonal_fee_yesterday"]),
            "avg_national_fee_today": _round2(row["avg_national_fee_today"]),
            "avg_national_fee_yesterday": _round2(row["avg_national_fee_yesterday"]),
            "count": int(row["count"]),
        }
        for _, row in price_df.iterrows()
    ]

    top_level = (category_level or "l1").lower()
    if top_level == "l2":
        top_select = '"l1_category" AS l1_category, "l2_category" AS l2_category'
        top_group  = '"l1_category", "l2_category"'
    else:
        top_select = '"l1_category" AS l1_category, CAST(NULL AS VARCHAR) AS l2_category'
        top_group  = '"l1_category"'

    top_df = con.execute(f"""
        SELECT {top_select},
               AVG(("Local Difference" + "Zonal Difference" + "National Difference") / 3.0) AS avg_change,
               COUNT(*) AS count
        FROM merged WHERE {where_sql}
        GROUP BY {top_group}
        ORDER BY avg_change DESC LIMIT 10
    """, params).fetchdf()

    top_categories_by_change = [
        {
            "l1_category": row["l1_category"] or "unknown",
            "l2_category": _nn(row["l2_category"]),
            "category": (row["l2_category"] or row["l1_category"]) or "unknown",
            "avg_change": _round2(row["avg_change"]),
            "count": int(row["count"]),
        }
        for _, row in top_df.iterrows()
    ]

    sort_col_map = {
        "l1_category": '"l1_category"',
        "l2_category": '"l2_category"',
        "local_difference": '"Local Difference"',
        "zonal_difference": '"Zonal Difference"',
        "national_difference": '"National Difference"',
        "local_fee_today": '"Local_Today (INR)"',
        "zonal_fee_today": '"Zonal_Today (INR)"',
        "national_fee_today": '"National_Today (INR)"',
        "local_fee_yesterday": '"Local_Yesterday (INR)"',
        "zonal_fee_yesterday": '"Zonal_Yesterday (INR)"',
        "national_fee_yesterday": '"National_Yesterday (INR)"',
    }
    sort_col = sort_col_map[sort_by]
    order_kw = "ASC" if sort_dir == "asc" else "DESC"
    offset = (page - 1) * page_size

    table_total = con.execute(f"SELECT COUNT(*) FROM merged WHERE {where_sql}", params).fetchone()[0]
    table_df = con.execute(f"""
        SELECT "l1_category" AS l1_category, "l2_category" AS l2_category,
               "Weight slabs" AS weight_slab, "Weight" AS weight,
               "Price_Today (INR)" AS price_range_today, "Price_Yesterday (INR)" AS price_range_yesterday,
               "Local_Today (INR)" AS local_fee_today, "Zonal_Today (INR)" AS zonal_fee_today, "National_Today (INR)" AS national_fee_today,
               "Local_Yesterday (INR)" AS local_fee_yesterday, "Zonal_Yesterday (INR)" AS zonal_fee_yesterday, "National_Yesterday (INR)" AS national_fee_yesterday,
               "Local Difference" AS local_difference, "Zonal Difference" AS zonal_difference, "National Difference" AS national_difference,
               Variance AS variance, "Range Source" AS range_source
        FROM merged WHERE {where_sql}
        ORDER BY {sort_col} {order_kw} NULLS LAST
        LIMIT {page_size} OFFSET {offset}
    """, params).fetchdf()

    table_rows = [
        {
            "id": _row_id(row["l1_category"], row["l2_category"], row["weight_slab"], row["weight"], row["price_range_today"]),
            "l1_category": row["l1_category"] or "",
            "l2_category": _nn(row["l2_category"]),
            "weight_slab": _nn(row["weight_slab"]),
            "weight": _nn(row["weight"]),
            "price_range_today": _nn(row["price_range_today"]),
            "price_range_yesterday": _nn(row["price_range_yesterday"]),
            "local_fee_today": _nn(row["local_fee_today"]),
            "zonal_fee_today": _nn(row["zonal_fee_today"]),
            "national_fee_today": _nn(row["national_fee_today"]),
            "local_fee_yesterday": _nn(row["local_fee_yesterday"]),
            "zonal_fee_yesterday": _nn(row["zonal_fee_yesterday"]),
            "national_fee_yesterday": _nn(row["national_fee_yesterday"]),
            "local_difference": _nn(row["local_difference"]),
            "zonal_difference": _nn(row["zonal_difference"]),
            "national_difference": _nn(row["national_difference"]),
            "variance": _nn(row["variance"]),
            "range_source": _nn(row["range_source"]),
        }
        for _, row in table_df.iterrows()
    ]

    con.close()

    table = {
        "rows": table_rows,
        "page": page,
        "page_size": page_size,
        "total_rows": int(table_total),
        "total_pages": max(1, math.ceil(table_total / page_size)) if table_total else 1,
    }

    return {
        "today_date": t.isoformat(),
        "yesterday_date": y.isoformat(),
        "today_collection": today_name,
        "yesterday_collection": yesterday_name,
        "kpis": kpis,
        "fee_by_weight_slab": fee_by_weight_slab,
        "weight_slab_distribution": weight_slab_distribution,
        "fee_by_price_range": fee_by_price_range,
        "top_categories_by_change": top_categories_by_change,
        "top_categories_level": top_level,
        "table": table,
        "filters_applied": {
            "category_level": category_level,
            "category_value": category_value,
            "weight_slab": weight_slab,
            "weight": weight,
            "price_range": price_range,
            "keyword": keyword,
            "sort_by": sort_by,
            "sort_dir": sort_dir,
        },
    }


# --------------------------------------------------------------------------
# /export
# --------------------------------------------------------------------------
@reverseShippingFeeRouter.get("/export")
async def export_reverse_shipping_fee_data(
    today_date: Optional[str] = Query(None),
    yesterday_date: Optional[str] = Query(None),
    category_level: Optional[Literal["l1", "l2"]] = Query(None),
    category_value: Optional[str] = Query(None),
    weight_slab: Optional[str] = Query(None),
    weight: Optional[str] = Query(None),
    price_range: Optional[str] = Query(None),
    keyword: Optional[str] = Query(None),
    sort_by: Literal[
        "l1_category", "l2_category",
        "local_difference", "zonal_difference", "national_difference",
        "local_fee_today", "zonal_fee_today", "national_fee_today",
        "local_fee_yesterday", "zonal_fee_yesterday", "national_fee_yesterday",
    ] = Query("l1_category"),
    sort_dir: Literal["asc", "desc"] = Query("asc"),
):
    merged, con, t, y, today_name, yesterday_name = await _load_and_merge(today_date, yesterday_date)
    where_sql, params = _build_where(category_level, category_value, weight_slab, weight, price_range, keyword)

    sort_col_map = {
        "l1_category": '"l1_category"',
        "l2_category": '"l2_category"',
        "local_difference": '"Local Difference"',
        "zonal_difference": '"Zonal Difference"',
        "national_difference": '"National Difference"',
        "local_fee_today": '"Local_Today (INR)"',
        "zonal_fee_today": '"Zonal_Today (INR)"',
        "national_fee_today": '"National_Today (INR)"',
        "local_fee_yesterday": '"Local_Yesterday (INR)"',
        "zonal_fee_yesterday": '"Zonal_Yesterday (INR)"',
        "national_fee_yesterday": '"National_Yesterday (INR)"',
    }
    sort_col = sort_col_map[sort_by]
    order_kw = "ASC" if sort_dir == "asc" else "DESC"

    df = con.execute(f"""
        SELECT * FROM merged WHERE {where_sql}
        ORDER BY {sort_col} {order_kw} NULLS LAST
    """, params).fetchdf()

    con.close()

    def csv_generator():
        output = io.StringIO()
        writer = csv.writer(output, lineterminator="\n")
        headers = [
            "L1 Category", "L2 Category", "Weight Slab", "Weight",
            "Price Today", "Local Today", "Zonal Today", "National Today",
            "Price Yesterday", "Local Yesterday", "Zonal Yesterday", "National Yesterday",
            "Local Difference", "Zonal Difference", "National Difference",
            "Variance", "Range Source",
        ]
        writer.writerow(headers)
        yield "\ufeff" + output.getvalue()

        for _, row in df.iterrows():
            output.seek(0)
            output.truncate(0)
            writer.writerow([
                row["l1_category"], row["l2_category"], row["Weight slabs"], row["Weight"],
                row["Price_Today (INR)"], row["Local_Today (INR)"], row["Zonal_Today (INR)"], row["National_Today (INR)"],
                row["Price_Yesterday (INR)"], row["Local_Yesterday (INR)"], row["Zonal_Yesterday (INR)"], row["National_Yesterday (INR)"],
                row["Local Difference"], row["Zonal Difference"], row["National Difference"],
                row["Variance"], row["Range Source"],
            ])
            yield output.getvalue()

    filename = f"reverse_shipping_fee_export_{t.isoformat()}_{y.isoformat()}.csv"
    return StreamingResponse(
        csv_generator(),
        media_type="text/csv",
        headers={"Content-Disposition": f"attachment; filename={filename}"},
    )