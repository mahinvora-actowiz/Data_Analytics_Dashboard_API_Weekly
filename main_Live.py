"""
FastAPI application for product comparison - FULLY OPTIMIZED.
Queries pre-processed data from DuckDB for sub-second responses.
"""
import os
import datetime
import asyncio
import threading
from typing import List, Dict, Any, Optional
from collections import defaultdict
from functools import lru_cache

import duckdb
import psutil
from fastapi import FastAPI, Query, HTTPException

from config import (
    DB_PATH,PORT, LEVELS, ALLOWED_PRICE_RANGES,
    PRICE_DIST_RANGES, RATINGS_DIST_RANGES,
    PRICE_DIFF_RANGES, RATINGS_DIFF_RANGES,
    RATING_CHANGE_THRESHOLD, DUCKDB_THREADS,
    DB_SEMAPHORE_SIZE,
    PRICE_BUCKET_TO_RANGE, RATINGS_BUCKET_TO_RANGE,
    PRICE_DIFF_BUCKET_TO_RANGE, RATINGS_DIFF_BUCKET_TO_RANGE,
    DISCOUNT_MRP_DIST_RANGES, DISCOUNT_MRP_BUCKET_TO_RANGE,
)

# Try to import optional routers
try:
    from brands_sellers import brands_router, sellers_router
    from offers_api import offers_router
    from fixed_fee_duckdb import fixedFeeRouter
    from reverse_shipping_fee_duckdb import reverseShippingFeeRouter
    from fixed_fee_api_qa import fixedFeeQARouter
    from reverse_shipping_fee_api_qa import reverseShippingFeeQARouter
    from commission_api_qa import commissionQARouter
    from cross_sheet_comparision_api_qa import crossSheetComparisonRouter
    from rate_card_etl_api import etlRouter
    HAS_ROUTERS = True
    print("✅ All routers successfully loaded!")
except ImportError as e:
    print(f"❌ CRITICAL IMPORT ERROR: {e}")
    HAS_ROUTERS = False

# ---------------------------------------------------------------------------
# App setup
# ---------------------------------------------------------------------------
app = FastAPI(title="Product Comparison API", version="11.0.0")

if HAS_ROUTERS:
    app.include_router(brands_router)
    app.include_router(sellers_router)
    app.include_router(offers_router)
    app.include_router(fixedFeeRouter)
    app.include_router(reverseShippingFeeRouter)
    app.include_router(fixedFeeQARouter)
    app.include_router(reverseShippingFeeQARouter)
    app.include_router(commissionQARouter)
    app.include_router(crossSheetComparisonRouter)
    app.include_router(etlRouter)
DB_SEMAPHORE = asyncio.Semaphore(DB_SEMAPHORE_SIZE)

# _GLOBAL_CON: Optional[duckdb.DuckDBPyConnection] = None
# _CON_LOCK = threading.Lock()


# def get_db_connection() -> duckdb.DuckDBPyConnection:
#     """Get a shared read-only DuckDB connection (thread-safe)."""
#     global _GLOBAL_CON
#     if _GLOBAL_CON is None:
#         with _CON_LOCK:
#             if _GLOBAL_CON is None:
#                 _GLOBAL_CON = duckdb.connect(DB_PATH, read_only=True)
#                 _GLOBAL_CON.execute(f"SET threads={DUCKDB_THREADS}")
#                 _GLOBAL_CON.execute("SET preserve_insertion_order=false")
#                 _GLOBAL_CON.execute("SET enable_progress_bar=false")
#                 _GLOBAL_CON.execute("SET temp_directory='./db/temp'")
#     return _GLOBAL_CON

# Create a thread-local storage object
_thread_local = threading.local()

def get_db_connection() -> duckdb.DuckDBPyConnection:
    """Get a thread-local read-only DuckDB connection (truly thread-safe)."""
    # Check if this specific thread already has a connection
    if not hasattr(_thread_local, "con"):
        _thread_local.con = duckdb.connect(DB_PATH, read_only=True)
        _thread_local.con.execute(f"SET threads={DUCKDB_THREADS}")
        _thread_local.con.execute("SET preserve_insertion_order=false")
        _thread_local.con.execute("SET enable_progress_bar=false")
        _thread_local.con.execute("SET temp_directory='./db/temp'")
        
    return _thread_local.con


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def safe_sql_str(val: Any) -> str:
    """Escape single quotes for SQL."""
    return str(val).replace("'", "''")


def get_price_filter_sql(price_range: str, prefix: str = "") -> str:
    """Build SQL price filter clause."""
    col = f"{prefix}product_price" if prefix else "product_price"
    
    # 🚀 NEW: Base condition to exclude null, blank, N/A, and 0
    base_condition = f"TRY_CAST({col} AS DOUBLE) > 0" 
    
    if price_range not in ALLOWED_PRICE_RANGES or price_range == "1=1":
        return base_condition
        
    if price_range == "1000+":
        return f"{base_condition} AND {col} >= 1000"
        
    min_val, max_val = map(int, price_range.split("-"))
    return f"{base_condition} AND {col} >= {min_val} AND {col} < {max_val}"

def get_stock_price_filter_sql(price_range: str, prefix: str = "") -> str:
    """
    Price filter for stock analysis ONLY.
    Does NOT enforce TRY_CAST(product_price AS DOUBLE) > 0.
    """
    if price_range not in ALLOWED_PRICE_RANGES or price_range == "1=1":
        return "1=1"

    col = f"{prefix}product_price" if prefix else "product_price"
    cast_col = f"TRY_CAST({col} AS DOUBLE)"

    if price_range == "1000+":
        return f"{cast_col} >= 1000"

    min_val, max_val = map(int, price_range.split("-"))
    return f"{cast_col} >= {min_val} AND {cast_col} < {max_val}"

def normalize_category_values(category_values: Optional[List[str]]) -> List[str]:
    """Normalize category values list."""
    if category_values is None:
        return ["all"]
    cleaned = [v.strip() for v in category_values if v and v.strip()]
    return cleaned if cleaned else ["all"]


def table_name_for_date(date_str: str) -> str:
    """Convert date string to table name."""
    return f"day_{date_str.replace('-', '')}"


def bucket_to_range(bucket: int, mapping: dict) -> str:
    """Convert bucket index to range label using pre-computed mapping."""
    return mapping.get(bucket, mapping[None])


def build_category_filter(
    category_level: str,
    category_values: List[str],
    prefix: str = "d1."
) -> str:
    """Build SQL category filter clause."""
    is_all = any(v.lower() == "all" for v in category_values)
    if is_all:
        return "1=1"

    formatted = ", ".join([f"'{safe_sql_str(v)}'" for v in category_values])
    col = f"{prefix}{category_level}" if prefix else category_level

    return f"{col} IN ({formatted})"


# Cache filter metadata (rarely changes per day)
@lru_cache(maxsize=128)
def get_filter_metadata_cached(table_name: str, date_str: str, price_range: str) -> dict:
    """Get available filters for the UI (cached per day)."""
    con = get_db_connection()
    row = con.execute(f"""
        SELECT 
            MIN(product_price), MAX(product_price), AVG(product_price),
            LIST(DISTINCT l1), LIST(DISTINCT l2),
            LIST(DISTINCT l3), LIST(DISTINCT l4)
        FROM {table_name}
        WHERE TRY_CAST(product_price AS DOUBLE) > 0  -- 🚀 ADDED
    """).fetchone()

    return {
        "available_price_ranges": [r for r in ALLOWED_PRICE_RANGES if r != "1=1"],
        "price_statistics": {
            "min": round(float(row[0] or 0), 2),
            "max": round(float(row[1] or 0), 2),
            "avg": round(float(row[2] or 0), 2),
        },
        "available_category_levels": LEVELS,
        "category_values_by_level": {
            "l1": sorted([v for v in (row[3] or []) if v]),
            "l2": sorted([v for v in (row[4] or []) if v]),
            "l3": sorted([v for v in (row[5] or []) if v]),
            "l4": sorted([v for v in (row[6] or []) if v]),
        },
        "current_price_filter": price_range,
    }

def build_delivery_tag_filter(delivery_tags: Optional[List[str]], prefix: str = "") -> str:
    """Build SQL delivery filter. Returns '1=1' when not set or 'all'."""
    tags = [t.strip() for t in (delivery_tags or []) if t and t.strip()]
    if not tags or any(t.lower() == "all" for t in tags):
        return "1=1"
    formatted = ", ".join(f"'{safe_sql_str(t)}'" for t in tags)
    return f"{prefix}delivery IN ({formatted})"  

# Helper to safely convert to int
def safe_int(val) -> int:
    """Convert value to int, defaulting to 0."""
    return int(val) if val is not None else 0


def safe_float(val, decimals: int = 2) -> float:
    """Convert value to float, defaulting to 0.0."""
    return round(float(val), decimals) if val is not None else 0.0


# ---------------------------------------------------------------------------
# Core comparison logic
# ---------------------------------------------------------------------------
def run_comparison(
    yesterday_date: str,
    today_date: str,
    category_level: str,
    category_values: List[str],
    price_range: str,
    rating_change_threshold: int,
    delivery_tags: Optional[List[str]] = None,
) -> Dict[str, Any]:
    con = get_db_connection()
    y_table = table_name_for_date(yesterday_date)
    t_table = table_name_for_date(today_date)

    # Verify both tables exist
    for tbl, d in [(y_table, yesterday_date), (t_table, today_date)]:
        exists = con.execute(
            "SELECT 1 FROM information_schema.tables WHERE table_name = ?", [tbl]
        ).fetchone()
        if not exists:
            raise HTTPException(
                status_code=404,
                detail=f"Data for {d} not imported. Run: python etl_import.py {d.replace('-', '')}",
            )

    category_values = normalize_category_values(category_values)

    # Delivery tag filters, one per table alias ("1=1" when not requested)
    dt_single = build_delivery_tag_filter(delivery_tags)
    dt_y = build_delivery_tag_filter(delivery_tags, "d1.")
    dt_t = build_delivery_tag_filter(delivery_tags, "d2.")

    cat_filter = f"{build_category_filter(category_level, category_values)} AND {dt_y}"
    price_filter_today = f"{get_price_filter_sql(price_range, 'd2.')} AND {dt_t}"
    price_filter_single = f"{get_price_filter_sql(price_range)} AND {dt_single}"
    cat_filter_single = f"{build_category_filter(category_level, category_values, prefix='')} AND {dt_single}"

    stock_price_filter_single = get_stock_price_filter_sql(price_range)
    stock_price_filter_today = f"{get_stock_price_filter_sql(price_range, 'd2.')} AND {dt_t}"
    stock_price_filter_yesterday = get_stock_price_filter_sql(price_range, "d1.")

    # ------------------------------------------------------------------
    # 1. Filter metadata (cached)
    # ------------------------------------------------------------------
    filter_metadata = get_filter_metadata_cached(y_table, yesterday_date, price_range)

    # ------------------------------------------------------------------
    # 2. Overall counts (yesterday & today) + category counts via ROLLUP
    # ------------------------------------------------------------------
    y_counts = con.execute(f"""
        SELECT l1, l2, l3, l4,
               GROUPING(l1) AS g1, GROUPING(l2) AS g2,
               GROUPING(l3) AS g3, GROUPING(l4) AS g4,
               COUNT(*) AS cnt
        FROM {y_table}
        WHERE TRY_CAST(product_price AS DOUBLE) > 0 AND {dt_single} -- 🚀 ADDED
        GROUP BY ROLLUP(l1, l2, l3, l4)
    """).fetchall()

    t_counts = con.execute(f"""
        SELECT l1, l2, l3, l4,
               GROUPING(l1) AS g1, GROUPING(l2) AS g2,
               GROUPING(l3) AS g3, GROUPING(l4) AS g4,
               COUNT(*) AS cnt
        FROM {t_table}
        WHERE {price_filter_single}
        GROUP BY ROLLUP(l1, l2, l3, l4)
    """).fetchall()

    # --- DEBUG BLOCK ---
    print(f"\n🚨 DEBUG y_counts first row length: {len(y_counts[0]) if y_counts else 0}")
    print(f"🚨 DEBUG t_counts first row length: {len(t_counts[0]) if t_counts else 0}\n")
    # -------------------

    def parse_rollup(rows):
        maps = {"l1": {}, "l2": {}, "l3": {}, "l4": {}}
        total = 0
        for r in rows:
            l1, l2, l3, l4, g1, g2, g3, g4, cnt = r
            if g1 and g2 and g3 and g4:
                total = cnt
            elif g2:
                maps["l1"][(l1,)] = cnt
            elif g3:
                maps["l2"][(l1, l2)] = cnt
            elif g4:
                maps["l3"][(l1, l2, l3)] = cnt
            else:
                maps["l4"][(l1, l2, l3, l4)] = cnt
        return maps, total

    y_maps, yesterday_count = parse_rollup(y_counts)
    t_maps, today_count = parse_rollup(t_counts)

    # ------------------------------------------------------------------
    # 3. Mega query: matched products + metrics at all hierarchy levels
    # ------------------------------------------------------------------
    mega_query = f"""
        SELECT 
            d1.l1, d1.l2, d1.l3, d1.l4,
            GROUPING(d1.l1) AS g1, GROUPING(d1.l2) AS g2,
            GROUPING(d1.l3) AS g3, GROUPING(d1.l4) AS g4,
            COUNT(*) AS matched,
            SUM(CASE WHEN d2.product_price > d1.product_price THEN 1 ELSE 0 END) AS price_inc,
            SUM(CASE WHEN d2.product_price < d1.product_price THEN 1 ELSE 0 END) AS price_dec,
            SUM(CASE WHEN d2.product_price = d1.product_price THEN 1 ELSE 0 END) AS price_same,
            SUM(CASE WHEN d2.number_of_ratings > d1.number_of_ratings THEN 1 ELSE 0 END) AS rat_inc,
            SUM(CASE WHEN d2.number_of_ratings < d1.number_of_ratings THEN 1 ELSE 0 END) AS rat_dec,
            SUM(CASE WHEN d2.number_of_ratings = d1.number_of_ratings THEN 1 ELSE 0 END) AS rat_same,
            AVG(d1.product_price) AS y_avg_price,
            AVG(d2.product_price) AS t_avg_price,
            AVG(d1.number_of_ratings) AS y_avg_rat,
            AVG(d2.number_of_ratings) AS t_avg_rat,
            AVG(CAST(d1.maximum_retail_price AS DOUBLE)) AS y_avg_mrp,
            AVG(CAST(d2.maximum_retail_price AS DOUBLE)) AS t_avg_mrp,
            AVG(CAST(d1.platform_fee AS DOUBLE)) AS y_avg_pf,
            AVG(CAST(d2.platform_fee AS DOUBLE)) AS t_avg_pf
        FROM {y_table} d1
        INNER JOIN {t_table} d2 ON d1.product_id = d2.product_id
        WHERE {cat_filter}
          AND {price_filter_today}
          AND TRY_CAST(d1.product_price AS DOUBLE) > 0
        GROUP BY GROUPING SETS (
            (),
            (d1.l1),
            (d1.l1, d1.l2),
            (d1.l1, d1.l2, d1.l3),
            (d1.l1, d1.l2, d1.l3, d1.l4)
        )
    """
    mega_rows = con.execute(mega_query).fetchall()

    overall_metrics = None
    joined_maps = {"l1": {}, "l2": {}, "l3": {}, "l4": {}}
    category_averages = []
    target_level_idx = LEVELS.index(category_level)

    for row in mega_rows:
        l1, l2, l3, l4 = row[0], row[1], row[2], row[3]
        g1, g2, g3, g4 = row[4], row[5], row[6], row[7]
        metrics = row[8:15]
        avgs = row[15:23]

        if g1 and g2 and g3 and g4:
            overall_metrics = row
        elif g2:
            joined_maps["l1"][(l1,)] = metrics
            if target_level_idx == 0:
                category_averages.append({
                    "category_name": l1,
                    "value": {
                        "yesterday_avg_price": safe_float(avgs[0]),
                        "today_avg_price": safe_float(avgs[1]),
                        "yesterday_avg_number_of_ratings": safe_float(avgs[2]),
                        "today_avg_number_of_ratings": safe_float(avgs[3]),
                        "product_count": safe_int(row[8]),
                        "yesterday_avg_maximum_retail_price": safe_float(avgs[4]),
                        "today_avg_maximum_retail_price": safe_float(avgs[5]),
                        "yesterday_avg_platform_fee": safe_float(avgs[6]),
                        "today_avg_platform_fee": safe_float(avgs[7]),

                    },
                })
        elif g3:
            joined_maps["l2"][(l1, l2)] = metrics
            if target_level_idx == 1:
                category_averages.append({
                    "category_name": l2,
                    "value": {
                        "yesterday_avg_price": safe_float(avgs[0]),
                        "today_avg_price": safe_float(avgs[1]),
                        "yesterday_avg_number_of_ratings": safe_float(avgs[2]),
                        "today_avg_number_of_ratings": safe_float(avgs[3]),
                        "product_count": safe_int(row[8]),
                        "yesterday_avg_maximum_retail_price": safe_float(avgs[4]),
                        "today_avg_maximum_retail_price": safe_float(avgs[5]),
                        "yesterday_avg_platform_fee": safe_float(avgs[6]),
                        "today_avg_platform_fee": safe_float(avgs[7]),

                    },
                })
        elif g4:
            joined_maps["l3"][(l1, l2, l3)] = metrics
            if target_level_idx == 2:
                category_averages.append({
                    "category_name": l3,
                    "value": {
                        "yesterday_avg_price": safe_float(avgs[0]),
                        "today_avg_price": safe_float(avgs[1]),
                        "yesterday_avg_number_of_ratings": safe_float(avgs[2]),
                        "today_avg_number_of_ratings": safe_float(avgs[3]),
                        "product_count": safe_int(row[8]),
                        "yesterday_avg_maximum_retail_price": safe_float(avgs[4]),
                        "today_avg_maximum_retail_price": safe_float(avgs[5]),
                        "yesterday_avg_platform_fee": safe_float(avgs[6]),
                        "today_avg_platform_fee": safe_float(avgs[7]),

                    },
                })
        else:
            joined_maps["l4"][(l1, l2, l3, l4)] = metrics
            if target_level_idx == 3:
                category_averages.append({
                    "category_name": l4,
                    "value": {
                        "yesterday_avg_price": safe_float(avgs[0]),
                        "today_avg_price": safe_float(avgs[1]),
                        "yesterday_avg_number_of_ratings": safe_float(avgs[2]),
                        "today_avg_number_of_ratings": safe_float(avgs[3]),
                        "product_count": safe_int(row[8]),
                        "yesterday_avg_maximum_retail_price": safe_float(avgs[4]),
                        "today_avg_maximum_retail_price": safe_float(avgs[5]),
                        "yesterday_avg_platform_fee": safe_float(avgs[6]),
                        "today_avg_platform_fee": safe_float(avgs[7]),

                    },
                })

    if overall_metrics is None:
        overall_metrics = [0] * 19

    # ------------------------------------------------------------------
    # 4. Top 5 products (price/rating inc/dec)
    #    🚀 FIXED: Removed duplicate execution
    # ------------------------------------------------------------------
    top5_query = f"""
        WITH joined AS MATERIALIZED (
            SELECT 
                d1.product_id, 
                d1.l1, d1.l2, d1.l3, d1.l4,
                d1.product_price AS y_price, 
                d2.product_price AS t_price,
                (d2.product_price - d1.product_price) AS price_diff,
                d1.number_of_ratings AS y_ratings, 
                d2.number_of_ratings AS t_ratings,
                (d2.number_of_ratings - d1.number_of_ratings) AS rating_diff
            FROM {y_table} d1
            INNER JOIN {t_table} d2 ON d1.product_id = d2.product_id
            WHERE {cat_filter} AND {price_filter_today}
            AND TRY_CAST(d1.product_price AS DOUBLE) > 0
        )
        (SELECT 'price_inc' AS change_type, product_id, l1, l2, l3, l4,
                y_price, t_price, price_diff, y_ratings, t_ratings, rating_diff
         FROM joined WHERE price_diff > 0 ORDER BY price_diff DESC LIMIT 5)
        UNION ALL
        (SELECT 'price_dec' AS change_type, product_id, l1, l2, l3, l4,
                y_price, t_price, price_diff, y_ratings, t_ratings, rating_diff
         FROM joined WHERE price_diff < 0 ORDER BY price_diff ASC LIMIT 5)
        UNION ALL
        (SELECT 'rating_inc' AS change_type, product_id, l1, l2, l3, l4,
                y_price, t_price, price_diff, y_ratings, t_ratings, rating_diff
         FROM joined WHERE rating_diff > 0 AND rating_diff < {rating_change_threshold}
         ORDER BY rating_diff DESC LIMIT 5)
        UNION ALL
        (SELECT 'rating_dec' AS change_type, product_id, l1, l2, l3, l4,
                y_price, t_price, price_diff, y_ratings, t_ratings, rating_diff
         FROM joined WHERE rating_diff < 0 AND rating_diff > -{rating_change_threshold}
         ORDER BY rating_diff ASC LIMIT 5)
    """
    top5_rows = con.execute(top5_query).fetchall()

    def format_product_rows(rows, type_name):
        return [
            {
                "product_id": r[1],
                "category": f"{r[2]} > {r[3]} > {r[4]} > {r[5]}",
                "yesterday_price": safe_float(r[6]),
                "today_price": safe_float(r[7]),
                "price_change": safe_float(r[8]),
                "yesterday_rating": safe_int(r[9]),
                "today_rating": safe_int(r[10]),
                "rating_change": safe_int(r[11]),
            }
            for r in rows
            if r[0] == type_name
        ]

    # ------------------------------------------------------------------
    # 5A. Price diff distribution (overall + by category)
    # ------------------------------------------------------------------
    price_diff_dist_query = f"""
        SELECT 
            CASE WHEN GROUPING(d1.{category_level}) = 1 THEN '__OVERALL__'
                 ELSE CAST(d1.{category_level} AS VARCHAR) END AS category,
            LEAST(CAST(FLOOR(ABS(d2.product_price - d1.product_price) / 50) AS INTEGER), 20) AS bucket,
            SUM(CASE WHEN d2.product_price > d1.product_price THEN 1 ELSE 0 END) AS inc_count,
            SUM(CASE WHEN d2.product_price < d1.product_price THEN 1 ELSE 0 END) AS dec_count,
            AVG(CASE WHEN d2.product_price > d1.product_price THEN d2.product_price ELSE NULL END) AS inc_avg_price,
            AVG(CASE WHEN d2.product_price < d1.product_price THEN d2.product_price ELSE NULL END) AS dec_avg_price
        FROM {y_table} d1
        INNER JOIN {t_table} d2 ON d1.product_id = d2.product_id
        WHERE {cat_filter} AND {price_filter_today}
          AND TRY_CAST(d1.product_price AS DOUBLE) > 0
          AND d2.product_price <> d1.product_price
        GROUP BY GROUPING SETS (
            (bucket),
            (d1.{category_level}, bucket)
        )
    """
    price_diff_rows = con.execute(price_diff_dist_query).fetchall()

    price_inc_map = {pr: 0 for pr in PRICE_DIFF_RANGES}
    price_dec_map = {pr: 0 for pr in PRICE_DIFF_RANGES}
    
    # 🚀 UPDATED: Added inc_avg_price and dec_avg_price to the default dict
    cat_price_diff_dist = defaultdict(lambda: {
        r: {"increase_count": 0, "decrease_count": 0, "inc_avg_price": 0.0, "dec_avg_price": 0.0} 
        for r in PRICE_DIFF_RANGES
    })

    # 🚀 UPDATED: Unpack the 6 columns now returned by the query
    for cat, bucket, inc, dec, inc_avg, dec_avg in price_diff_rows:
        rng = bucket_to_range(bucket, PRICE_DIFF_BUCKET_TO_RANGE)
        if cat == "__OVERALL__":
            price_inc_map[rng] += safe_int(inc)
            price_dec_map[rng] += safe_int(dec)
        else:
            cat_price_diff_dist[cat][rng]["increase_count"] += safe_int(inc)
            cat_price_diff_dist[cat][rng]["decrease_count"] += safe_int(dec)
            
            # Only update the average if there were actually items in that bucket
            if inc_avg is not None:
                cat_price_diff_dist[cat][rng]["inc_avg_price"] = safe_float(inc_avg)
            if dec_avg is not None:
                cat_price_diff_dist[cat][rng]["dec_avg_price"] = safe_float(dec_avg)

    price_diff_distribution = [
        {
            "price_diff_range": pr,
            "increase_count": price_inc_map[pr],
            "decrease_count": price_dec_map[pr],
        }
        for pr in PRICE_DIFF_RANGES
    ]

    # ------------------------------------------------------------------
    # 5B. Average Price Difference Distribution (overall + by category)
    # ------------------------------------------------------------------
    avg_price_diff_query = f"""
        SELECT 
            source,
            CASE WHEN GROUPING(category) = 1 THEN '__OVERALL__' ELSE category END AS category,
            bucket,
            AVG(product_price) AS avg_price,
            COUNT(*) AS product_count
        FROM (
            SELECT 'yesterday' AS source, {category_level} AS category,
                   LEAST(CAST(FLOOR(product_price / 50) AS INTEGER), 20) AS bucket,
                   product_price
            FROM {y_table}
            WHERE TRY_CAST(product_price AS DOUBLE) > 0 AND {dt_single}
            UNION ALL
            SELECT 'today', {category_level},
                   LEAST(CAST(FLOOR(product_price / 50) AS INTEGER), 20),
                   product_price
            FROM {t_table}
            WHERE {price_filter_single}
        ) sub
        GROUP BY GROUPING SETS (
            (source, bucket),
            (source, category, bucket)
        )
    """
    avg_price_diff_rows = con.execute(avg_price_diff_query).fetchall()

    # Separate yesterday and today averages per bucket
    y_avg_price_map = defaultdict(lambda: {r: 0.0 for r in PRICE_DIFF_RANGES})
    t_avg_price_map = defaultdict(lambda: {r: 0.0 for r in PRICE_DIFF_RANGES})
    overall_y_avg = {pr: 0.0 for pr in PRICE_DIFF_RANGES}
    overall_t_avg = {pr: 0.0 for pr in PRICE_DIFF_RANGES}

    for source, cat, bucket, avg_price, count in avg_price_diff_rows:
        rng = bucket_to_range(bucket, PRICE_DIFF_BUCKET_TO_RANGE)
        avg_val = safe_float(avg_price)
        if cat == "__OVERALL__":
            if source == "yesterday":
                overall_y_avg[rng] = avg_val
            else:
                overall_t_avg[rng] = avg_val
        else:
            if source == "yesterday":
                y_avg_price_map[cat][rng] = avg_val
            else:
                t_avg_price_map[cat][rng] = avg_val

    avg_price_diff_distribution = [
        {
            "price_diff_range": pr,
            "yesterday_avg_price": overall_y_avg[pr],
            "today_avg_price": overall_t_avg[pr],
            "avg_price_diff": safe_float(overall_t_avg[pr] - overall_y_avg[pr]),
        }
        for pr in PRICE_DIFF_RANGES
    ]

    # ------------------------------------------------------------------
    # 5C. Average Discount on MRP Difference Distribution (overall + by category)
    # ------------------------------------------------------------------
    avg_discount_mrp_diff_query = f"""
        SELECT 
            source,
            CASE WHEN GROUPING(category) = 1 THEN '__OVERALL__' ELSE category END AS category,
            bucket,
            AVG(discount_on_mrp) AS avg_discount,
            COUNT(*) AS product_count
        FROM (
            SELECT 
                'yesterday' AS source,
                {category_level} AS category,
                LEAST(CAST(FLOOR(product_price / 50) AS INTEGER), 20) AS bucket,
                discount_on_mrp
            FROM {y_table}
            WHERE {price_filter_single}
              AND {cat_filter_single}

            UNION ALL

            SELECT 
                'today' AS source,
                {category_level} AS category,
                LEAST(CAST(FLOOR(product_price / 50) AS INTEGER), 20) AS bucket,
                discount_on_mrp
            FROM {t_table}
            WHERE {price_filter_single}
              AND {cat_filter_single}
        ) sub
        GROUP BY GROUPING SETS (
            (source, bucket),
            (source, category, bucket)
        )
    """
    avg_discount_mrp_diff_rows = con.execute(avg_discount_mrp_diff_query).fetchall()

    # Separate yesterday and today averages per bucket
    y_avg_discount_mrp_map = defaultdict(lambda: {r: 0.0 for r in PRICE_DIFF_RANGES})
    t_avg_discount_mrp_map = defaultdict(lambda: {r: 0.0 for r in PRICE_DIFF_RANGES})
    overall_y_avg_discount = {pr: 0.0 for pr in PRICE_DIFF_RANGES}
    overall_t_avg_discount = {pr: 0.0 for pr in PRICE_DIFF_RANGES}

    for source, cat, bucket, avg_discount, count in avg_discount_mrp_diff_rows:
        rng = bucket_to_range(bucket, PRICE_DIFF_BUCKET_TO_RANGE)
        avg_val = safe_float(avg_discount)
        if cat == "__OVERALL__":
            if source == "yesterday":
                overall_y_avg_discount[rng] = avg_val
            else:
                overall_t_avg_discount[rng] = avg_val
        else:
            if source == "yesterday":
                y_avg_discount_mrp_map[cat][rng] = avg_val
            else:
                t_avg_discount_mrp_map[cat][rng] = avg_val

    avg_discount_mrp_diff_distribution = [
        {
            "price_diff_range": pr,
            "yesterday_avg_discount_on_mrp": overall_y_avg_discount[pr],
            "today_avg_discount_on_mrp": overall_t_avg_discount[pr],
            "avg_discount_on_mrp_diff": safe_float(overall_t_avg_discount[pr] - overall_y_avg_discount[pr]),
        }
        for pr in PRICE_DIFF_RANGES
    ]


    # ------------------------------------------------------------------
    # 6. Rating diff distribution (overall + by category)
    # ------------------------------------------------------------------
    rating_diff_dist_query = f"""
        SELECT 
            CASE WHEN GROUPING(d1.{category_level}) = 1 THEN '__OVERALL__'
                 ELSE CAST(d1.{category_level} AS VARCHAR) END AS category,
            LEAST(CAST(FLOOR(ABS(d2.number_of_ratings - d1.number_of_ratings) / 50) AS INTEGER), 20) AS bucket,
            SUM(CASE WHEN d2.number_of_ratings > d1.number_of_ratings THEN 1 ELSE 0 END) AS inc_count,
            SUM(CASE WHEN d2.number_of_ratings < d1.number_of_ratings THEN 1 ELSE 0 END) AS dec_count
        FROM {y_table} d1
        INNER JOIN {t_table} d2 ON d1.product_id = d2.product_id
        WHERE {cat_filter} AND {price_filter_today}
          AND TRY_CAST(d1.product_price AS DOUBLE) > 0
          AND d2.number_of_ratings <> d1.number_of_ratings
        GROUP BY GROUPING SETS (
            (bucket),
            (d1.{category_level}, bucket)
        )
    """
    rating_diff_rows = con.execute(rating_diff_dist_query).fetchall()

    rat_inc_map = {rr: 0 for rr in RATINGS_DIFF_RANGES}
    rat_dec_map = {rr: 0 for rr in RATINGS_DIFF_RANGES}
    cat_rating_diff_dist = defaultdict(lambda: {
        r: {"increase_count": 0, "decrease_count": 0} for r in RATINGS_DIFF_RANGES
    })

    for cat, bucket, inc, dec in rating_diff_rows:
        rng = bucket_to_range(bucket, RATINGS_DIFF_BUCKET_TO_RANGE)
        if cat == "__OVERALL__":
            rat_inc_map[rng] += safe_int(inc)
            rat_dec_map[rng] += safe_int(dec)
        else:
            cat_rating_diff_dist[cat][rng]["increase_count"] += safe_int(inc)
            cat_rating_diff_dist[cat][rng]["decrease_count"] += safe_int(dec)

    rating_diff_distribution = [
        {
            "rating_diff_range": rr,
            "increase_count": rat_inc_map[rr],
            "decrease_count": rat_dec_map[rr],
        }
        for rr in RATINGS_DIFF_RANGES
    ]

    # ------------------------------------------------------------------
    # 7. Absolute price distribution (overall + by category)
    # ------------------------------------------------------------------
    price_dist_query = f"""
        SELECT 
            source,
            CASE WHEN GROUPING(category) = 1 THEN '__OVERALL__' ELSE category END AS category,
            bucket,
            COUNT(*) AS cnt
        FROM (
            SELECT 'yesterday' AS source, {category_level} AS category, price_bucket AS bucket
            FROM {y_table}
            WHERE TRY_CAST(product_price AS DOUBLE) > 0 AND {cat_filter_single}
            UNION ALL
            SELECT 'today', {category_level}, price_bucket
            FROM {t_table}
            WHERE {price_filter_single} AND {cat_filter_single}
        ) sub
        GROUP BY GROUPING SETS (
            (source, bucket),
            (source, category, bucket)
        )
    """
    price_dist_rows = con.execute(price_dist_query).fetchall()

    y_price_dist = {pr: 0 for pr in PRICE_DIST_RANGES}
    t_price_dist = {pr: 0 for pr in PRICE_DIST_RANGES}
    cat_price_dist = defaultdict(lambda: {
        r: {"yesterday_count": 0, "today_count": 0} for r in PRICE_DIST_RANGES
    })

    for source, cat, bucket, cnt in price_dist_rows:
        rng = bucket_to_range(bucket, PRICE_BUCKET_TO_RANGE)
        cnt_int = safe_int(cnt)
        if cat == "__OVERALL__":
            if source == "yesterday":
                y_price_dist[rng] += cnt_int
            else:
                t_price_dist[rng] += cnt_int
        else:
            key = "yesterday_count" if source == "yesterday" else "today_count"
            cat_price_dist[cat][rng][key] += cnt_int

    price_distribution = [
        {
            "price_range": pr,
            "yesterday_count": y_price_dist[pr],
            "today_count": t_price_dist[pr],
        }
        for pr in PRICE_DIST_RANGES
    ]

    # ------------------------------------------------------------------
    # 8. Absolute ratings distribution (overall + by category)
    # ------------------------------------------------------------------
    rating_dist_query = f"""
        SELECT 
            source,
            CASE WHEN GROUPING(category) = 1 THEN '__OVERALL__' ELSE category END AS category,
            bucket,
            COUNT(*) AS cnt
        FROM (
            SELECT 'yesterday' AS source, {category_level} AS category, rating_bucket AS bucket
            FROM {y_table}
            WHERE TRY_CAST(product_price AS DOUBLE) > 0 AND {cat_filter_single}
            UNION ALL
            SELECT 'today', {category_level}, rating_bucket
            FROM {t_table}
            WHERE {price_filter_single} AND {cat_filter_single}
        ) sub
        GROUP BY GROUPING SETS (
            (source, bucket),
            (source, category, bucket)
        )
    """
    rating_dist_rows = con.execute(rating_dist_query).fetchall()

    y_rat_dist = {rr: 0 for rr in RATINGS_DIST_RANGES}
    t_rat_dist = {rr: 0 for rr in RATINGS_DIST_RANGES}
    cat_ratings_dist = defaultdict(lambda: {
        r: {"yesterday_count": 0, "today_count": 0} for r in RATINGS_DIST_RANGES
    })

    for source, cat, bucket, cnt in rating_dist_rows:
        rng = bucket_to_range(bucket, RATINGS_BUCKET_TO_RANGE)
        cnt_int = safe_int(cnt)
        if cat == "__OVERALL__":
            if source == "yesterday":
                y_rat_dist[rng] += cnt_int
            else:
                t_rat_dist[rng] += cnt_int
        else:
            key = "yesterday_count" if source == "yesterday" else "today_count"
            cat_ratings_dist[cat][rng][key] += cnt_int

    ratings_distribution = [
        {
            "rating_range": rr,
            "yesterday_count": y_rat_dist[rr],
            "today_count": t_rat_dist[rr],
        }
        for rr in RATINGS_DIST_RANGES
    ]

    # ------------------------------------------------------------------
    # 9. Stock analysis (overall + by category)
    # 🚀 UPDATED: Do NOT force product_price > 0 for stock counts
    # ------------------------------------------------------------------
    stock_query = f"""
        SELECT 
            source,
            CASE WHEN GROUPING(category) = 1 THEN '__OVERALL__' ELSE category END AS category,
            stock_status,
            COUNT(*) AS cnt
        FROM (
            SELECT 'yesterday' AS source,
                   d1.{category_level} AS category,
                   CASE WHEN LOWER(d1.is_sold_out) = 'true' THEN 'out_of_stock' ELSE 'in_stock' END AS stock_status
            FROM {y_table} d1
            WHERE {stock_price_filter_single}
              AND {cat_filter}

            UNION ALL

            SELECT 'today' AS source,
                   d1.{category_level} AS category,
                   CASE WHEN LOWER(d1.is_sold_out) = 'true' THEN 'out_of_stock' ELSE 'in_stock' END AS stock_status
            FROM {t_table} d1
            WHERE {stock_price_filter_single}
              AND {cat_filter}
        ) sub
        GROUP BY GROUPING SETS (
            (source, stock_status),
            (source, category, stock_status)
        )
    """
    stock_rows = con.execute(stock_query).fetchall()

    overall_stock = {
        "yesterday_in_stock": 0, "yesterday_out_of_stock": 0,
        "today_in_stock": 0, "today_out_of_stock": 0,
    }
    cat_stock_stats = defaultdict(lambda: {
        "yesterday_in_stock": 0, "yesterday_out_of_stock": 0,
        "today_in_stock": 0, "today_out_of_stock": 0,
        "in_stock_to_out_of_stock": 0, "out_of_stock_to_in_stock": 0,
        "in_stock_to_in_stock": 0, "out_of_stock_to_out_of_stock": 0,
    })

    for source, cat, status, cnt in stock_rows:
        cnt_int = safe_int(cnt)
        if cat == "__OVERALL__":
            key = f"{source}_{status}"
            overall_stock[key] = cnt_int
        else:
            key = f"{source}_{status}"
            cat_stock_stats[cat][key] = cnt_int

    # Stock transitions by category
    stock_transition_query = f"""
        SELECT 
            d1.{category_level} AS category,
            CASE WHEN LOWER(d1.is_sold_out) = 'true' THEN 'out_of_stock' ELSE 'in_stock' END AS y_status,
            CASE WHEN LOWER(d2.is_sold_out) = 'true' THEN 'out_of_stock' ELSE 'in_stock' END AS t_status,
            COUNT(*) AS cnt
        FROM {y_table} d1
        INNER JOIN {t_table} d2 ON d1.product_id = d2.product_id
        WHERE {cat_filter}
          AND {stock_price_filter_yesterday}
          AND {stock_price_filter_today}
        GROUP BY category, y_status, t_status
    """
    for cat, y_status, t_status, cnt in con.execute(stock_transition_query).fetchall():
        key = f"{y_status}_to_{t_status}"
        cat_stock_stats[cat][key] = safe_int(cnt)
        
    # ------------------------------------------------------------------
    # 10. Coupon count distribution (overall + by category)
    # ------------------------------------------------------------------
    coupon_count_query = f"""
        SELECT 
            source,
            CASE WHEN GROUPING(category) = 1 THEN '__OVERALL__' ELSE category END AS category,
            coupon_count,
            COUNT(*) AS product_cnt,
            SUM(coupon_count) AS total_coupons
        FROM (
            SELECT 
                'yesterday' AS source,
                {category_level} AS category,
                COALESCE(coupon_count, 0) AS coupon_count
            FROM {y_table}
            WHERE {price_filter_single}
              AND {cat_filter_single}

            UNION ALL

            SELECT 
                'today' AS source,
                {category_level} AS category,
                COALESCE(coupon_count, 0) AS coupon_count
            FROM {t_table}
            WHERE {price_filter_single}
              AND {cat_filter_single}
        ) sub
        GROUP BY GROUPING SETS (
            (source, coupon_count),
            (source, category, coupon_count)
        )
    """
    coupon_rows = con.execute(coupon_count_query).fetchall()

    overall_coupon_counts = defaultdict(lambda: {"yesterday_count": 0, "today_count": 0})
    overall_total_coupons = {"yesterday": 0, "today": 0}
    cat_coupon_counts = defaultdict(lambda: defaultdict(lambda: {"yesterday_count": 0, "today_count": 0}))
    cat_coupon_totals = defaultdict(lambda: {"yesterday_total": 0, "today_total": 0})

    for source, cat, cc, prod_cnt, total in coupon_rows:
        cc_int = safe_int(cc)
        prod_cnt_int = safe_int(prod_cnt)
        total_int = safe_int(total)
        
        if cat == "__OVERALL__":
            key = "yesterday_count" if source == "yesterday" else "today_count"
            overall_coupon_counts[cc_int][key] = prod_cnt_int
            # 🚀 FIXED: Use += to SUM across all coupon_count buckets
            if source == "yesterday":
                overall_total_coupons["yesterday"] += total_int
            else:
                overall_total_coupons["today"] += total_int
        else:
            key = "yesterday_count" if source == "yesterday" else "today_count"
            cat_coupon_counts[cat][cc_int][key] = prod_cnt_int
            # 🚀 FIXED: Use += to SUM across all coupon_count buckets
            if source == "yesterday":
                cat_coupon_totals[cat]["yesterday_total"] += total_int
            else:
                cat_coupon_totals[cat]["today_total"] += total_int

    coupon_count_distribution = [
        {
            "coupon_count": cc,
            "yesterday_count": overall_coupon_counts[cc]["yesterday_count"],
            "today_count": overall_coupon_counts[cc]["today_count"],
        }
        for cc in sorted(overall_coupon_counts.keys())
    ]

    # ------------------------------------------------------------------
    # 11. Coupon title distribution (overall + by category)
    # ------------------------------------------------------------------
    coupon_title_query = f"""
        SELECT 
            source,
            CASE WHEN GROUPING(category) = 1 THEN '__OVERALL__' ELSE category END AS category,
            title,
            COUNT(*) AS cnt
        FROM (
            SELECT 
                'yesterday' AS source,
                {category_level} AS category,
                UNNEST(coupon_titles) AS title
            FROM {y_table}
            WHERE {price_filter_single}
              AND {cat_filter_single}

            UNION ALL

            SELECT 
                'today' AS source,
                {category_level} AS category,
                UNNEST(coupon_titles) AS title
            FROM {t_table}
            WHERE {price_filter_single}
              AND {cat_filter_single}
        ) sub
        WHERE title IS NOT NULL
          AND TRIM(title) != ''
        GROUP BY GROUPING SETS (
            (source, title),
            (source, category, title)
        )
    """
    title_rows = con.execute(coupon_title_query).fetchall()

    overall_titles = defaultdict(lambda: {"yesterday_count": 0, "today_count": 0})
    cat_titles = defaultdict(lambda: defaultdict(lambda: {"yesterday_count": 0, "today_count": 0}))

    for source, cat, title, cnt in title_rows:
        cnt_int = safe_int(cnt)
        if cat == "__OVERALL__":
            key = "yesterday_count" if source == "yesterday" else "today_count"
            overall_titles[title][key] = cnt_int
        else:
            key = "yesterday_count" if source == "yesterday" else "today_count"
            cat_titles[cat][title][key] = cnt_int

    coupon_title_distribution = [
        {
            "title": title,
            "yesterday_count": overall_titles[title]["yesterday_count"],
            "today_count": overall_titles[title]["today_count"],
        }
        for title in sorted(overall_titles.keys())
    ]

    # ------------------------------------------------------------------
    # 13. Average Coupon Value Analysis (overall + by category)
    # 🚀 UPDATED: Uses native coupon_values array instead of regex parsing titles
    # ------------------------------------------------------------------
    avg_coupon_value_query = f"""
        WITH unnested_coupons AS (
            SELECT 
                source,
                category,
                val AS discount_value
            FROM (
                SELECT 
                    'yesterday' AS source,
                    {category_level} AS category,
                    UNNEST(coupon_values) AS val
                FROM {y_table}
                WHERE {price_filter_single}
                  AND {cat_filter_single}

                UNION ALL

                SELECT 
                    'today' AS source,
                    {category_level} AS category,
                    UNNEST(coupon_values) AS val
                FROM {t_table}
                WHERE {price_filter_single}
                  AND {cat_filter_single}
            ) sub
            WHERE val IS NOT NULL
              AND val > 0
        ),
        overall_stats AS (
            SELECT 
                source,
                '__OVERALL__' AS category,
                AVG(discount_value) AS avg_discount,
                COUNT(*) AS coupon_count,
                SUM(discount_value) AS total_discount_value
            FROM unnested_coupons
            GROUP BY source
        ),
        category_stats AS (
            SELECT 
                source,
                category,
                AVG(discount_value) AS avg_discount,
                COUNT(*) AS coupon_count,
                SUM(discount_value) AS total_discount_value
            FROM unnested_coupons
            GROUP BY source, category
        )
        SELECT * FROM overall_stats
        UNION ALL
        SELECT * FROM category_stats
    """
    avg_coupon_rows = con.execute(avg_coupon_value_query).fetchall()

    # Initialize structures
    overall_avg_coupon = {
        "yesterday_avg": 0.0, "today_avg": 0.0,
        "yesterday_total_value": 0.0, "today_total_value": 0.0,
        "yesterday_count": 0, "today_count": 0
    }
    cat_avg_coupon = defaultdict(lambda: {
        "yesterday_avg": 0.0, "today_avg": 0.0,
        "yesterday_total_value": 0.0, "today_total_value": 0.0,
        "yesterday_count": 0, "today_count": 0
    })

    # Parse results (matches: source, category, avg_discount, coupon_count, total_discount_value)
    for source, cat, avg_val, count, total_val in avg_coupon_rows:
        avg_float = safe_float(avg_val, 2)
        total_float = safe_float(total_val, 2)
        count_int = safe_int(count)
        
        if cat == "__OVERALL__":
            if source == "yesterday":
                overall_avg_coupon["yesterday_avg"] = avg_float
                overall_avg_coupon["yesterday_total_value"] = total_float
                overall_avg_coupon["yesterday_count"] = count_int
            else:
                overall_avg_coupon["today_avg"] = avg_float
                overall_avg_coupon["today_total_value"] = total_float
                overall_avg_coupon["today_count"] = count_int
        else:
            if source == "yesterday":
                cat_avg_coupon[cat]["yesterday_avg"] = avg_float
                cat_avg_coupon[cat]["yesterday_total_value"] = total_float
                cat_avg_coupon[cat]["yesterday_count"] = count_int
            else:
                cat_avg_coupon[cat]["today_avg"] = avg_float
                cat_avg_coupon[cat]["today_total_value"] = total_float
                cat_avg_coupon[cat]["today_count"] = count_int

    # ------------------------------------------------------------------
    # 14. Average Discount on MRP Analysis (overall + by category)
    # ------------------------------------------------------------------
    avg_discount_mrp_query = f"""
        SELECT 
            source,
            CASE WHEN GROUPING(category) = 1 THEN '__OVERALL__' ELSE category END AS category,
            AVG(discount_on_mrp) AS avg_discount,
            COUNT(*) AS product_count,
            SUM(discount_on_mrp) AS total_discount_value
        FROM (
            SELECT 
                'yesterday' AS source,
                {category_level} AS category,
                discount_on_mrp
            FROM {y_table}
            WHERE {price_filter_single}
              AND {cat_filter_single}

            UNION ALL

            SELECT 
                'today' AS source,
                {category_level} AS category,
                discount_on_mrp
            FROM {t_table}
            WHERE {price_filter_single}
              AND {cat_filter_single}
        ) sub
        GROUP BY GROUPING SETS (
            (source),
            (source, category)
        )
    """
    avg_discount_mrp_rows = con.execute(avg_discount_mrp_query).fetchall()
    
    # Initialize structures
    overall_avg_discount_mrp = {
        "yesterday_avg": 0.0, "today_avg": 0.0,
        "yesterday_total_value": 0.0, "today_total_value": 0.0,
        "yesterday_count": 0, "today_count": 0
    }
    cat_avg_discount_mrp = defaultdict(lambda: {
        "yesterday_avg": 0.0, "today_avg": 0.0,
        "yesterday_total_value": 0.0, "today_total_value": 0.0,
        "yesterday_count": 0, "today_count": 0
    })

    # Parse results (matches: source, category, avg_discount, product_count, total_discount_value)
    for source, cat, avg_val, count, total_val in avg_discount_mrp_rows:
        avg_float = safe_float(avg_val, 2)
        total_float = safe_float(total_val, 2)
        count_int = safe_int(count)
        
        if cat == "__OVERALL__":
            if source == "yesterday":
                overall_avg_discount_mrp["yesterday_avg"] = avg_float
                overall_avg_discount_mrp["yesterday_total_value"] = total_float
                overall_avg_discount_mrp["yesterday_count"] = count_int
            else:
                overall_avg_discount_mrp["today_avg"] = avg_float
                overall_avg_discount_mrp["today_total_value"] = total_float
                overall_avg_discount_mrp["today_count"] = count_int
        else:
            if source == "yesterday":
                cat_avg_discount_mrp[cat]["yesterday_avg"] = avg_float
                cat_avg_discount_mrp[cat]["yesterday_total_value"] = total_float
                cat_avg_discount_mrp[cat]["yesterday_count"] = count_int
            else:
                cat_avg_discount_mrp[cat]["today_avg"] = avg_float
                cat_avg_discount_mrp[cat]["today_total_value"] = total_float
                cat_avg_discount_mrp[cat]["today_count"] = count_int
    
    # ------------------------------------------------------------------
    # 15. Discount on MRP distribution (overall + by category)
    # ------------------------------------------------------------------
    discount_mrp_dist_query = f"""
        SELECT 
            source,
            CASE WHEN GROUPING(category) = 1 THEN '__OVERALL__' ELSE category END AS category,
            discount_on_mrp_bucket AS bucket,
            COUNT(*) AS cnt
        FROM (
            SELECT 
                'yesterday' AS source,
                {category_level} AS category,
                discount_on_mrp_bucket
            FROM {y_table}
            WHERE {price_filter_single}
              AND {cat_filter_single}

            UNION ALL

            SELECT 
                'today' AS source,
                {category_level} AS category,
                discount_on_mrp_bucket
            FROM {t_table}
            WHERE {price_filter_single}
              AND {cat_filter_single}
        ) sub
        GROUP BY GROUPING SETS (
            (source, bucket),
            (source, category, bucket)
        )
    """
    discount_mrp_dist_rows = con.execute(discount_mrp_dist_query).fetchall()

    y_discount_mrp_dist = {pr: 0 for pr in DISCOUNT_MRP_DIST_RANGES}
    t_discount_mrp_dist = {pr: 0 for pr in DISCOUNT_MRP_DIST_RANGES}
    cat_discount_mrp_dist = defaultdict(lambda: {
        r: {"yesterday_count": 0, "today_count": 0} for r in DISCOUNT_MRP_DIST_RANGES
    })

    for source, cat, bucket, cnt in discount_mrp_dist_rows:
        rng = DISCOUNT_MRP_BUCKET_TO_RANGE.get(bucket, "1000+")
        cnt_int = safe_int(cnt)
        if cat == "__OVERALL__":
            if source == "yesterday":
                y_discount_mrp_dist[rng] += cnt_int
            else:
                t_discount_mrp_dist[rng] += cnt_int
        else:
            key = "yesterday_count" if source == "yesterday" else "today_count"
            cat_discount_mrp_dist[cat][rng][key] += cnt_int

    discount_mrp_distribution = [
        {
            "discount_on_mrp_range": pr,
            "yesterday_count": y_discount_mrp_dist[pr],
            "today_count": t_discount_mrp_dist[pr],
        }
        for pr in DISCOUNT_MRP_DIST_RANGES
    ]

    # ------------------------------------------------------------------
    # 12. Assemble category_wise output
    # ------------------------------------------------------------------
    target_lvl = category_level
    
    # 🚀 OPTIMIZED: Use set union instead of multiple loops
    all_cats = set()
    for key in y_maps[target_lvl]:
        all_cats.add(key[target_level_idx])
    for key in t_maps[target_lvl]:
        all_cats.add(key[target_level_idx])
    for key in joined_maps[target_lvl]:
        all_cats.add(key[target_level_idx])

    category_wise = []
    for key, metrics in joined_maps[target_lvl].items():
        cat_name = key[target_level_idx]
        matched = safe_int(metrics[0])
        price_inc = safe_int(metrics[1])
        price_dec = safe_int(metrics[2])
        price_same = safe_int(metrics[3])
        rat_inc = safe_int(metrics[4])
        rat_dec = safe_int(metrics[5])
        rat_same = safe_int(metrics[6])

        if price_inc == 0 and price_dec == 0 and rat_inc == 0 and rat_dec == 0:
            continue

        # Build category coupon count distribution
        cat_cc = cat_coupon_counts.get(cat_name, {})
        cat_all_counts = sorted(cat_cc.keys())
        cat_coupon_dist = [
            {
                "coupon_count": cc,
                "yesterday_count": cat_cc[cc]["yesterday_count"],
                "today_count": cat_cc[cc]["today_count"],
            }
            for cc in cat_all_counts
        ]

        # Build category title distribution
        cat_t = cat_titles.get(cat_name, {})
        cat_title_dist = [
            {
                "title": title,
                "yesterday_count": data["yesterday_count"],
                "today_count": data["today_count"],
            }
            for title, data in sorted(cat_t.items())
        ]

        # Build price diff distribution for this category
        cpd = cat_price_diff_dist.get(cat_name, {})
        cat_price_diff_list = [
            {
                "price_diff_range": pr,
                "increase_count": cpd.get(pr, {}).get("increase_count", 0),
                "decrease_count": cpd.get(pr, {}).get("decrease_count", 0),
                "inc_avg_price": cpd.get(pr, {}).get("inc_avg_price", 0.0),  
                "dec_avg_price": cpd.get(pr, {}).get("dec_avg_price", 0.0),   
            }
            for pr in PRICE_DIFF_RANGES
        ]

        cat_y_avg = y_avg_price_map.get(cat_name, {})
        cat_t_avg = t_avg_price_map.get(cat_name, {})
        cat_avg_price_diff_list = [
            {
                "price_diff_range": pr,
                "yesterday_avg_price": cat_y_avg.get(pr, 0.0),
                "today_avg_price": cat_t_avg.get(pr, 0.0),
                "avg_price_diff": safe_float(cat_t_avg.get(pr, 0.0) - cat_y_avg.get(pr, 0.0)),
            }
            for pr in PRICE_DIFF_RANGES
        ]

        # Build avg discount on MRP diff distribution for this category
        cat_y_avg_discount = y_avg_discount_mrp_map.get(cat_name, {})
        cat_t_avg_discount = t_avg_discount_mrp_map.get(cat_name, {})
        cat_avg_discount_mrp_diff_list = [
            {
                "price_diff_range": pr,
                "yesterday_avg_discount_on_mrp": cat_y_avg_discount.get(pr, 0.0),
                "today_avg_discount_on_mrp": cat_t_avg_discount.get(pr, 0.0),
                "avg_discount_on_mrp_diff": safe_float(cat_t_avg_discount.get(pr, 0.0) - cat_y_avg_discount.get(pr, 0.0)),
            }
            for pr in PRICE_DIFF_RANGES
        ]

        # Build rating diff distribution for this category
        crd = cat_rating_diff_dist.get(cat_name, {})
        cat_rating_diff_list = [
            {
                "rating_diff_range": rr,
                "increase_count": crd.get(rr, {}).get("increase_count", 0),
                "decrease_count": crd.get(rr, {}).get("decrease_count", 0),
            }
            for rr in RATINGS_DIFF_RANGES
        ]

        # Build absolute price distribution for this category
        cp = cat_price_dist.get(cat_name, {})
        cat_price_list = [
            {
                "price_range": pr,
                "yesterday_count": cp.get(pr, {}).get("yesterday_count", 0),
                "today_count": cp.get(pr, {}).get("today_count", 0),
            }
            for pr in PRICE_DIST_RANGES
        ]

        # Build absolute rating distribution for this category
        cr = cat_ratings_dist.get(cat_name, {})
        cat_rating_list = [
            {
                "rating_range": rr,
                "yesterday_count": cr.get(rr, {}).get("yesterday_count", 0),
                "today_count": cr.get(rr, {}).get("today_count", 0),
            }
            for rr in RATINGS_DIST_RANGES
        ]

        stock = cat_stock_stats.get(cat_name, {
            "yesterday_in_stock": 0, "yesterday_out_of_stock": 0,
            "today_in_stock": 0, "today_out_of_stock": 0,
            "in_stock_to_out_of_stock": 0, "out_of_stock_to_in_stock": 0,
            "in_stock_to_in_stock": 0, "out_of_stock_to_out_of_stock": 0,
        })

        cat_avg_data = cat_avg_coupon.get(cat_name, {})
        cat_discount_mrp_data = cat_avg_discount_mrp.get(cat_name, {})
        cd = cat_discount_mrp_dist.get(cat_name, {})
        cat_discount_mrp_list = [
            {
                "discount_on_mrp_range": pr,
                "yesterday_count": cd.get(pr, {}).get("yesterday_count", 0),
                "today_count": cd.get(pr, {}).get("today_count", 0),
            }
            for pr in DISCOUNT_MRP_DIST_RANGES
        ]

        category_wise.append({
            "category": cat_name,
            "yesterday_file_count": safe_int(y_maps[target_lvl].get(key, 0)),
            "today_file_count": safe_int(t_maps[target_lvl].get(key, 0)),
            "matched_products": matched,
            "price": {
                "increased": price_inc,
                "decreased": price_dec,
                "same": price_same,
            },
            "rating": {
                "increased": rat_inc,
                "decreased": rat_dec,
                "same": rat_same,
            },
            "price_diff_distribution": cat_price_diff_list,
            "avg_price_diff_distribution": cat_avg_price_diff_list,
            "avg_discount_mrp_diff_distribution": cat_avg_discount_mrp_diff_list,
            "rating_diff_distribution": cat_rating_diff_list,
            "ratings_distribution": cat_rating_list,
            "price_distribution": cat_price_list,
            "stock": {
                "yesterday_in_stock": stock["yesterday_in_stock"],
                "yesterday_out_of_stock": stock["yesterday_out_of_stock"],
                "today_in_stock": stock["today_in_stock"],
                "today_out_of_stock": stock["today_out_of_stock"],
                "in_stock_to_out_of_stock": stock["in_stock_to_out_of_stock"],
                "out_of_stock_to_in_stock": stock["out_of_stock_to_in_stock"],
                "in_stock_to_in_stock": stock["in_stock_to_in_stock"],
                "out_of_stock_to_out_of_stock": stock["out_of_stock_to_out_of_stock"],
            },
            "coupon_analysis":{ 
                "coupon_count_distribution": cat_coupon_dist,
                "total_coupons": {
                    "yesterday_total": cat_coupon_totals.get(cat_name, {}).get("yesterday_total", 0),
                    "today_total": cat_coupon_totals.get(cat_name, {}).get("today_total", 0),
                },
                "coupon_title_distribution": cat_title_dist,
                "avg_coupon_value": {
                    "yesterday_avg": cat_avg_data.get("yesterday_avg", 0.0),
                    "today_avg": cat_avg_data.get("today_avg", 0.0),
                    "yesterday_total_value": cat_avg_data.get("yesterday_total_value", 0.0),
                    "today_total_value": cat_avg_data.get("today_total_value", 0.0),
                    "yesterday_count": cat_avg_data.get("yesterday_count", 0),
                    "today_count": cat_avg_data.get("today_count", 0),
                }
            },
            "avg_discount_on_mrp": {
                "yesterday_avg": cat_discount_mrp_data.get("yesterday_avg", 0.0),
                "today_avg": cat_discount_mrp_data.get("today_avg", 0.0),
                "yesterday_total_value": cat_discount_mrp_data.get("yesterday_total_value", 0.0),
                "today_total_value": cat_discount_mrp_data.get("today_total_value", 0.0),
                "yesterday_count": cat_discount_mrp_data.get("yesterday_count", 0),
                "today_count": cat_discount_mrp_data.get("today_count", 0),
            },
            "discount_on_mrp_distribution": cat_discount_mrp_list 
        })

    # ------------------------------------------------------------------
    # Final response
    # ------------------------------------------------------------------
    return {
        "status": "success",
        "filter_metadata": filter_metadata,
        "filters": {
            "yesterday_date": yesterday_date,
            "today_date": today_date,
            "price_range": price_range,
            "category_level": category_level,
            "category_values": category_values,
            "delivery_tag": delivery_tags or ["all"], 
        },
        "overall": {
            "yesterday_file_count": safe_int(yesterday_count),
            "today_file_count": safe_int(today_count),
            "matched_products": safe_int(overall_metrics[8]),
            "price": {
                "increased": safe_int(overall_metrics[9]),
                "decreased": safe_int(overall_metrics[10]),
                "same": safe_int(overall_metrics[11]),
            },
            "rating": {
                "increased": safe_int(overall_metrics[12]),
                "decreased": safe_int(overall_metrics[13]),
                "same": safe_int(overall_metrics[14]),
            },
        },
        "stock": overall_stock,
        "price_distribution": price_distribution,
        "ratings_distribution": ratings_distribution,
        "top_price_increased": format_product_rows(top5_rows, "price_inc"),
        "top_price_decreased": format_product_rows(top5_rows, "price_dec"),
        "top_rating_increased": format_product_rows(top5_rows, "rating_inc"),
        "top_rating_decreased": format_product_rows(top5_rows, "rating_dec"),
        "price_diff_distribution": price_diff_distribution,
        "avg_price_diff_distribution": avg_price_diff_distribution,
        "avg_discount_mrp_diff_distribution": avg_discount_mrp_diff_distribution,
        "rating_diff_distribution": rating_diff_distribution,
        "category_averages": category_averages,
        "category_wise": category_wise,
        "coupon_analysis":{
            "coupon_count_distribution": coupon_count_distribution,
            "total_coupons": overall_total_coupons,
            "coupon_title_distribution": coupon_title_distribution,
            "avg_coupon_value": overall_avg_coupon,
        },
        "avg_discount_on_mrp": overall_avg_discount_mrp, 
        "discount_mrp_distribution": discount_mrp_distribution,
    }

# ---------------------------------------------------------------------------
# API endpoints
# ---------------------------------------------------------------------------
@app.get("/compare", response_model=Dict[str, Any])
async def compare_products(
    yesterday_date: str = Query(...),
    today_date: str = Query(...),
    category_level: str = Query(...),
    category_values: Optional[List[str]] = Query(None),
    price_range: str = Query("1=1"),
    rating_change_threshold: int = Query(RATING_CHANGE_THRESHOLD, ge=0),
    delivery_tag: Optional[List[str]] = Query(None), 
):
    if category_level not in LEVELS:
        raise HTTPException(status_code=400, detail=f"Invalid category_level. Must be one of {LEVELS}")

    try:
        datetime.datetime.strptime(yesterday_date, "%Y-%m-%d")
        datetime.datetime.strptime(today_date, "%Y-%m-%d")
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid date format. Use YYYY-MM-DD")

    async with DB_SEMAPHORE:
        return await asyncio.to_thread(
            run_comparison,
            yesterday_date, today_date, category_level,
            normalize_category_values(category_values),
            price_range, rating_change_threshold,
            delivery_tag, 
        )


@app.get("/health")
async def health_check():
    return {
        "status": "healthy",
        "python_process_mb": psutil.Process().memory_info().rss / (1024 ** 2),
        "system_ram_percent": psutil.virtual_memory().percent,
        "db_exists": os.path.exists(DB_PATH),
    }


@app.get("/")
def root():
    return {"status": "success", "message": "Product Comparison API v11.0.0"}


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
                    "main_Live:app", 
                    host="0.0.0.0", 
                    port=PORT, 
                    workers=4
                )