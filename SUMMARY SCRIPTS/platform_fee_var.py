import duckdb
import os
from datetime import datetime, timedelta

# ============================================================
# CONFIG
# ============================================================

PARQUET_DIR = r"F:/Data_Analytics_Dashboard_API_Weekly/Data_Analytics_Dashboard_API_Weekly/Data/flipkart_data_files"

today = datetime.now() + timedelta(days=0)
yesterday = today - timedelta(days=1)

TODAY_STR = today.strftime("%Y%m%d")
YESTERDAY_STR = yesterday.strftime("%Y%m%d")

today_file = os.path.join(PARQUET_DIR, f"{TODAY_STR}.parquet")
yesterday_file = os.path.join(PARQUET_DIR, f"{YESTERDAY_STR}.parquet")

# ============================================================
# CHECK FILES
# ============================================================

if not os.path.exists(today_file):
    print(f"Today file not found: {today_file}")
    exit()

if not os.path.exists(yesterday_file):
    print(f"Yesterday file not found: {yesterday_file}")
    exit()

# ============================================================
# DUCKDB
# ============================================================

con = duckdb.connect()

con.execute("SET threads=8")
con.execute("SET memory_limit='8GB'")

# ============================================================
# GET 10 PRODUCTS WITH PLATFORM FEE VARIATION > ±5%
# ============================================================

query = f"""
SELECT
    t.product_id,

    TRY_CAST(y.platform_fee AS DOUBLE) AS yesterday_fee,
    TRY_CAST(t.platform_fee AS DOUBLE) AS today_fee,

    CASE
        WHEN COALESCE(TRY_CAST(y.platform_fee AS DOUBLE), 0) = 0
             AND COALESCE(TRY_CAST(t.platform_fee AS DOUBLE), 0) != 0
        THEN NULL

        ELSE
            (
                (
                    COALESCE(TRY_CAST(t.platform_fee AS DOUBLE), 0)
                    -
                    COALESCE(TRY_CAST(y.platform_fee AS DOUBLE), 0)
                )
                /
                COALESCE(TRY_CAST(y.platform_fee AS DOUBLE), 0)
            ) * 100
    END AS variation_pct

FROM read_parquet('{today_file}') t

JOIN read_parquet('{yesterday_file}') y
    ON t.product_id = y.product_id

WHERE
    TRY_CAST(t.product_price AS DOUBLE) > 0
    AND TRY_CAST(y.product_price AS DOUBLE) > 0

    AND (
        -- Yesterday fee = 0, Today fee != 0
        (
            COALESCE(TRY_CAST(y.platform_fee AS DOUBLE), 0) = 0
            AND COALESCE(TRY_CAST(t.platform_fee AS DOUBLE), 0) != 0
        )

        OR

        -- Fee changed by more than ±5%
        (
            COALESCE(TRY_CAST(y.platform_fee AS DOUBLE), 0) != 0
            AND
            ABS(
                (
                    COALESCE(TRY_CAST(t.platform_fee AS DOUBLE), 0)
                    -
                    COALESCE(TRY_CAST(y.platform_fee AS DOUBLE), 0)
                )
                /
                COALESCE(TRY_CAST(y.platform_fee AS DOUBLE), 0)
            ) > 0.05
        )
    )

LIMIT 10
"""

# ============================================================
# EXECUTE
# ============================================================

results = con.execute(query).fetchall()

# ============================================================
# PRINT
# ============================================================

print("\n" + "=" * 90)
print("PLATFORM FEE VARIATION — 10 PRODUCTS")
print(f"Today     : {TODAY_STR}")
print(f"Yesterday : {YESTERDAY_STR}")
print("=" * 90)

if not results:
    print("No products found with platform fee variation > ±5%.")

else:
    print(
        f"{'Product ID':<25}"
        f"{'Yesterday Fee':>18}"
        f"{'Today Fee':>18}"
        f"{'Variation %':>18}"
    )

    print("-" * 90)

    for product_id, yesterday_fee, today_fee, variation_pct in results:

        if variation_pct is None:
            variation_display = "NEW FEE"
        else:
            variation_display = f"{variation_pct:+.2f}%"

        print(
            f"{str(product_id):<25}"
            f"{str(yesterday_fee):>18}"
            f"{str(today_fee):>18}"
            f"{variation_display:>18}"
        )

print("=" * 90)

con.close()