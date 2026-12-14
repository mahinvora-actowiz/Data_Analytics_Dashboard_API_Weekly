import duckdb
import os
import sys
import time
import requests
from datetime import datetime, timedelta
from dotenv import load_dotenv

load_dotenv()

from job_logger import set_stage, set_results, add_error
# ==========================================
# CONFIGURATION
# ==========================================
# tomorrow = datetime.now() + timedelta(days=0)
_base = datetime.strptime(os.getenv("PROCESS_DATE"), "%d-%m-%Y") if os.getenv("PROCESS_DATE") else datetime.now()
tomorrow = _base + timedelta(days=0)

TODAY_STR =  tomorrow.strftime("%Y%m%d")
SLACK_DATE_STR = tomorrow.strftime("%Y-%m-%d") 

PARQUET_DIR = os.getenv("PARQUET_DIR")
DUCKDB_DIR = os.getenv("DUCKDB_DIR")
DUCKDB_FILE=os.getenv("DUCKDB_FILE")

PARQUET_FILE_PATH = os.path.join(PARQUET_DIR, f"{TODAY_STR}.parquet")

SLACK_NOTIFICATION = os.getenv("SLACK_NOTIFICATION", "true").lower() == "true"
SLACK_BOT_TOKEN = os.getenv("SLACK_BOT_TOKEN")
SLACK_CHANNEL = os.getenv("SLACK_CHANNEL")

# ==========================================
# SLACK HELPER
# ==========================================
def build_slack_message(action_type: str, data: dict) -> str:
    if action_type == "success":
        return f"✅ *Flipkart ETL Import Completed*\n• *Date:* {data.get('date')}\n• *Details:* {data.get('details')}"
    else:
        return f"🚨 *Flipkart ETL Import Failed*\n• *Date:* {data.get('date')}\n• *Error:* ```{data.get('error')}```"

def send_slack(action_type: str, data: dict):
    try:
        # FIX: Check the boolean value directly
        if not SLACK_NOTIFICATION:
            print("ℹ️ Slack notifications are disabled via SLACK_NOTIFICATION=false")
            return {"ok": True}
        
        # Safety check: ensure credentials are actually loaded
        if not SLACK_BOT_TOKEN or not SLACK_CHANNEL:
            print("⚠️ Slack notification skipped: SLACK_BOT_TOKEN or SLACK_CHANNEL is missing in .env")
            return {"ok": False}

        payload = {
            "channel": SLACK_CHANNEL, 
            "text": build_slack_message(action_type, data)
        }
        response = requests.post(
            "https://slack.com/api/chat.postMessage", 
            json=payload, 
            headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"}, 
            timeout=10
        )
        
        # Catch HTTP-level errors (e.g., 401 Unauthorized, 403 Forbidden)
        response.raise_for_status()
        
        result = response.json()
        if not result.get("ok"):
            print(f"⚠️ Slack API Error: {result.get('error')}")
        return result
        
    except requests.exceptions.RequestException as http_err:
        print(f"Slack Notification HTTP Error: {http_err}")
        return {"ok": False}
    except Exception as error:
        print(f"Slack Notification Error: {error}")
        return {"ok": False}
    
# ==========================================
# STEP 1b: IMPORT TO DUCKDB
# ==========================================
def step1b_import_to_duckdb(date_str: str) -> bool:
    print("\n" + "="*80)
    print(f" STEP 1b: IMPORTING {date_str} PARQUET TO DUCKDB ANALYTICS DB")
    print("="*80)

    set_stage("etl: importing parquet into DuckDB")

    duckdb_db_path = os.path.join(DUCKDB_DIR, DUCKDB_FILE)
    parquet_path = PARQUET_FILE_PATH
    table_name = f"day_{date_str}"

    if not os.path.exists(parquet_path):
        print(f"❌ Parquet file not found: {parquet_path}")
        return False

    # Robust connection with retry (Safety net in case API stop takes a moment to release OS lock)
    con = None
    max_retries = 12
    retry_delay = 5
    
    for attempt in range(max_retries):
        try:
            con = duckdb.connect(duckdb_db_path)
            break
        except duckdb.IOException as e:
            if "being used by another process" in str(e) or "locked" in str(e).lower():
                print(f"⚠️ Database locked. Retrying in {retry_delay} seconds... (Attempt {attempt + 1}/{max_retries})")
                time.sleep(retry_delay)
            else:
                raise e
    
    if con is None:
        raise RuntimeError("Failed to connect to DuckDB. Persistent lock detected.")

    con.execute("SET threads=8")
    con.execute("SET memory_limit='8GB'")

    try:
        existing = con.execute("SELECT table_name FROM information_schema.tables WHERE table_name = ?", [table_name]).fetchone()
        if existing:
            print(f"⏭️  {table_name} already exists. Dropping to re-import...")
            con.execute(f"DROP TABLE IF EXISTS {table_name}")

        print(f" Importing {parquet_path} → {table_name}...")

        schema_cols = set(row[0] for row in con.execute(f"SELECT * FROM read_parquet('{parquet_path}') LIMIT 0").description)
        def col(name, default):
            return name if name in schema_cols else default

        has_coupon = "user_coupon" in schema_cols
        if has_coupon:
            coupon_values_expr = "COALESCE((SELECT LIST(TRY_CAST(json_extract_string(NULLIF(TRIM(user_coupon), ''), '$.\"' || key || '\".\"Coupon Value\"') AS DOUBLE)) FROM UNNEST(json_keys(NULLIF(TRIM(user_coupon), ''))) AS t(key) WHERE t.key LIKE 'Coupons_%' AND t.key != 'Coupons Applied'), CAST([] AS DOUBLE[]))"
            coupon_titles_expr = "COALESCE((SELECT LIST(title) FROM (SELECT json_extract_string(NULLIF(TRIM(user_coupon), ''), '$.\"' || key || '\".title') AS title FROM UNNEST(json_keys(NULLIF(TRIM(user_coupon), ''))) AS t(key) WHERE t.key LIKE 'Coupons_%' AND t.key != 'Coupons Applied') sub WHERE title IS NOT NULL AND TRIM(title) != ''), CAST([] AS VARCHAR[]))"
            coupon_total_expr = "COALESCE((SELECT SUM(val) FROM UNNEST(COALESCE((SELECT LIST(TRY_CAST(json_extract_string(NULLIF(TRIM(user_coupon), ''), '$.\"' || key || '\".\"Coupon Value\"') AS DOUBLE)) FROM UNNEST(json_keys(NULLIF(TRIM(user_coupon), ''))) AS t(key) WHERE t.key LIKE 'Coupons_%' AND t.key != 'Coupons Applied'), CAST([] AS DOUBLE[]))) AS t(val)), 0.0)"
            coupon_avg_expr = "CASE WHEN COALESCE((SELECT COUNT(*) FROM UNNEST(COALESCE((SELECT LIST(TRY_CAST(json_extract_string(NULLIF(TRIM(user_coupon), ''), '$.\"' || key || '\".\"Coupon Value\"') AS DOUBLE)) FROM UNNEST(json_keys(NULLIF(TRIM(user_coupon), ''))) AS t(key) WHERE t.key LIKE 'Coupons_%' AND t.key != 'Coupons Applied'), CAST([] AS DOUBLE[]))) AS t(val) WHERE val IS NOT NULL), 0) = 0 THEN 0.0 ELSE COALESCE((SELECT AVG(val) FROM UNNEST(COALESCE((SELECT LIST(TRY_CAST(json_extract_string(NULLIF(TRIM(user_coupon), ''), '$.\"' || key || '\".\"Coupon Value\"') AS DOUBLE)) FROM UNNEST(json_keys(NULLIF(TRIM(user_coupon), ''))) AS t(key) WHERE t.key LIKE 'Coupons_%' AND t.key != 'Coupons Applied'), CAST([] AS DOUBLE[]))) AS t(val)), 0.0) END"
            coupon_count_expr = "COALESCE(TRY_CAST(json_extract_string(NULLIF(TRIM(user_coupon), ''), '$.\"Number of coupons applied\"') AS INTEGER), 0)"
        else:
            coupon_values_expr, coupon_titles_expr, coupon_total_expr, coupon_avg_expr, coupon_count_expr = "CAST([] AS DOUBLE[])", "CAST([] AS VARCHAR[])", "0.0", "0.0", "0"

        con.execute(f"""
            CREATE TABLE {table_name} AS
            SELECT 
                COALESCE(NULLIF(TRIM({col('product_id', "''")}), ''), '') AS product_id,
                COALESCE(TRY_CAST(REPLACE(TRIM({col('product_price', '0')}), ',', '') AS DOUBLE), 0) AS product_price,
                COALESCE(TRY_CAST(REPLACE(TRIM({col('discount_on_mrp', '0')}), ',', '') AS DOUBLE), 0) AS discount_on_mrp,
                LEAST(CAST(FLOOR(COALESCE(TRY_CAST(REPLACE(TRIM({col('discount_on_mrp', '0')}), ',', '') AS DOUBLE), 0) / 100) AS INTEGER), 10) AS discount_on_mrp_bucket,
                TRY_CAST(REPLACE(TRIM({col('number_of_ratings', '0')}), ',', '') AS BIGINT) AS number_of_ratings,
                COALESCE(NULLIF(TRIM({col('is_sold_out', "'FALSE'")}), ''), 'FALSE') AS is_sold_out,
                COALESCE(NULLIF(TRIM({col('l1', "'Blank'")}), ''), 'Blank') AS l1,
                COALESCE(NULLIF(TRIM({col('l2', "'Blank'")}), ''), 'Blank') AS l2,
                COALESCE(NULLIF(TRIM({col('l3', "'Blank'")}), ''), 'Blank') AS l3,
                COALESCE(NULLIF(TRIM({col('l4', "'Blank'")}), ''), 'Blank') AS l4,
                CAST({col('scraped_date', f"'{date_str}'")} AS DATE) AS scraped_date,
                {coupon_count_expr} AS coupon_count,
                {coupon_values_expr} AS coupon_values,
                {coupon_titles_expr} AS coupon_titles,
                {coupon_total_expr} AS total_coupon_value,
                {coupon_avg_expr} AS avg_coupon_value,
                LEAST(CAST(FLOOR(COALESCE(TRY_CAST(REPLACE(TRIM({col('product_price', '0')}), ',', '') AS DOUBLE), 0) / 100) AS INTEGER), 10) AS price_bucket,
                LEAST(COALESCE(CAST(FLOOR(TRY_CAST(REPLACE(TRIM({col('number_of_ratings', '0')}), ',', '') AS BIGINT) / 100) AS INTEGER), 10), 10) AS rating_bucket,
                COALESCE(TRY_CAST(REPLACE(TRIM({col('maximum_retail_price', '0')}), ',', '') AS DOUBLE), 0) AS maximum_retail_price,
                COALESCE(TRY_CAST(REPLACE(TRIM({col('platform_fee', '0')}), ',', '') AS DOUBLE), 0) AS platform_fee,
                NULLIF(TRIM({col('delivery_tag', col('delivery', 'CAST(NULL AS VARCHAR)'))}), '') AS delivery
            FROM read_parquet('{parquet_path}')
        """)
        
        print(" Creating indexes...")
        con.execute(f"CREATE INDEX IF NOT EXISTS idx_{table_name}_pid ON {table_name}(product_id)")
        con.execute(f"CREATE INDEX IF NOT EXISTS idx_{table_name}_l1 ON {table_name}(l1)")
        con.execute(f"CREATE INDEX IF NOT EXISTS idx_{table_name}_l12 ON {table_name}(l1, l2)")
        con.execute(f"CREATE INDEX IF NOT EXISTS idx_{table_name}_l123 ON {table_name}(l1, l2, l3)")
        con.execute(f"CREATE INDEX IF NOT EXISTS idx_{table_name}_l1234 ON {table_name}(l1, l2, l3, l4)")
        con.execute(f"CREATE INDEX IF NOT EXISTS idx_{table_name}_coupon_count ON {table_name}(coupon_count)")
        con.execute(f"CREATE INDEX IF NOT EXISTS idx_{table_name}_total_coupon ON {table_name}(total_coupon_value)")
        con.execute(f"CREATE INDEX IF NOT EXISTS idx_{table_name}_discount_mrp ON {table_name}(discount_on_mrp)")

        row_count = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
        print(f"✅ Imported {table_name}: {row_count:,} rows")
        set_results({"etl_table": table_name, "etl_rows": row_count})
        return True

    except Exception as e:
        print(f"❌ Error importing {date_str}: {e}")
        con.execute(f"DROP TABLE IF EXISTS {table_name}")
        raise
    finally:
        if con:
            con.close()

# ==========================================
# MAIN EXECUTION
# ==========================================
def main():
    print("\n" + "#"*80)
    print(f"# FLIPKART ETL IMPORT PIPELINE | DATE: {TODAY_STR}")
    print("#"*80)
    
    total_start = time.time()
    try:
        if not step1b_import_to_duckdb(TODAY_STR):
            raise RuntimeError("Step 1b (DuckDB Import) failed.")
        
        print("\n" + "="*80)
        print("🎉 ETL IMPORT COMPLETED SUCCESSFULLY!")
        print(f"⏱️  Total Execution Time: {time.time()-total_start:.1f}s")
        print("="*80)
        send_slack("success", {"date": SLACK_DATE_STR, "details": "DuckDB analytics table imported and indexed successfully."})
        sys.exit(0)
        
    except Exception as e:
        add_error(f"etl_import: {e}")
        print(f"\n❌ ETL Import Failed: {str(e)}")
        send_slack("error", {"date": SLACK_DATE_STR, "error": str(e)})
        sys.exit(1)

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⚠️ Pipeline terminated by user (Ctrl+C).")
        sys.exit(1)