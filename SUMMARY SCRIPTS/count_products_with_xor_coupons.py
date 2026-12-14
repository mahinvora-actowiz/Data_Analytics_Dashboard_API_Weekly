import duckdb
import os
from datetime import datetime, timedelta
from dotenv import load_dotenv

load_dotenv()

tomorrow = datetime.now() + timedelta(days=1)
TODAY_STR = "20260728"

PARQUET_DIR = os.getenv("PARQUET_DIR")

# We calculate YESTERDAY_STR dynamically based on it.
try:
    today_date = datetime.strptime(TODAY_STR, "%Y%m%d")
except ValueError:
    # Fallback if TODAY_STR isn't formatted correctly
    today_date = datetime.now()
    TODAY_STR = today_date.strftime("%Y%m%d")

yesterday_date = today_date - timedelta(days=1)
YESTERDAY_STR = yesterday_date.strftime("%Y%m%d")

today_parquet_path = os.path.join(PARQUET_DIR, f"{TODAY_STR}.parquet")
yesterday_parquet_path = os.path.join(PARQUET_DIR, f"{YESTERDAY_STR}.parquet")

# Ensure both files exist before querying
if not os.path.exists(today_parquet_path):
    raise FileNotFoundError(f"Today's file missing: {today_parquet_path}")
if not os.path.exists(yesterday_parquet_path):
    raise FileNotFoundError(f"Yesterday's file missing: {yesterday_parquet_path}")


# --- 2. DuckDB Query ---
query = f"""
    WITH today_data AS (
        SELECT 
            product_id, 
            -- Cast to DOUBLE for safe numeric price comparison
            TRY_CAST(product_price AS DOUBLE) AS product_price, 
            -- Clean up coupon field: remove whitespaces and treat empty strings as NULL
            NULLIF(TRIM(user_coupon), '') AS user_coupon
        FROM read_parquet('{today_parquet_path}')
    ),
    yesterday_data AS (
        SELECT 
            product_id, 
            TRY_CAST(product_price AS DOUBLE) AS product_price, 
            NULLIF(TRIM(user_coupon), '') AS user_coupon
        FROM read_parquet('{yesterday_parquet_path}')
    )
    SELECT COUNT(*) AS product_count
    FROM today_data t
    JOIN yesterday_data y ON t.product_id = y.product_id
    WHERE t.product_price = y.product_price
      -- XOR condition: Coupon exists in exactly ONE of the files
      AND (
          (t.user_coupon IS NOT NULL AND y.user_coupon IS NULL) OR
          (t.user_coupon IS NULL AND y.user_coupon IS NOT NULL)
      )
"""

# --- 3. Execute and Print ---
con = duckdb.connect()
result = con.execute(query).fetchone()
count = result[0]

print(f"Products with same price but coupon in exactly one file: {count}")