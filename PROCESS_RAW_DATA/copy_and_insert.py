import duckdb
import os
import shutil
import time
import gc
import sys
import json
import requests
from datetime import datetime, timezone, timedelta
from pathlib import Path
from typing import Tuple

if hasattr(sys.stdout, 'reconfigure'):
    sys.stdout.reconfigure(encoding='utf-8')
if hasattr(sys.stderr, 'reconfigure'):
    sys.stderr.reconfigure(encoding='utf-8')

import pandas as pd
import pyarrow.parquet as pq
from pymongo import MongoClient, errors
from bson.objectid import ObjectId
from dotenv import load_dotenv

load_dotenv()

from job_logger import set_stage, set_results, add_error
# ==========================================
# CONFIGURATION
# ==========================================
# tomorrow = datetime.now() + timedelta(days=1)
_base = datetime.strptime(os.getenv("PROCESS_DATE"), "%d-%m-%Y") if os.getenv("PROCESS_DATE") else datetime.now()
tomorrow = _base + timedelta(days=0)

TODAY_STR = tomorrow.strftime("%Y%m%d")
SLACK_DATE_STR = tomorrow.strftime("%Y-%m-%d")

BASE_NETWORK_PATH = os.getenv("BASE_NETWORK_PATH")
LOCAL_TEMP_DIR = os.getenv("LOCAL_TEMP_DIR")
PARQUET_DIR = os.getenv("PARQUET_DIR")

ROOT_DIR = os.path.join(BASE_NETWORK_PATH, TODAY_STR)
FOLDER_NAME = TODAY_STR
PARQUET_FILE_PATH = os.path.join(PARQUET_DIR, f"{TODAY_STR}.parquet")
LOCK_FILE_PATH = os.path.join(PARQUET_DIR, f"{TODAY_STR}.processed.lock")

MONGO_URI = os.getenv("MONGO_URI")
DATABASE_NAME = os.getenv("DATABASE_NAME")
BRANDS_COLLECTION = os.getenv("BRANDS_COLLECTION")
SELLERS_COLLECTION = os.getenv("SELLERS_COLLECTION")

SLACK_NOTIFICATION = os.getenv("SLACK_NOTIFICATION", "true").lower() == "true"
SLACK_BOT_TOKEN = os.getenv("SLACK_BOT_TOKEN")
SLACK_CHANNEL = os.getenv("SLACK_CHANNEL")

BATCH_SIZE = 10000
MAX_DATE_ERRORS_TO_PRINT = 5
MAX_RETRIES = 3

# ==========================================
# HELPER FUNCTIONS
# ==========================================
def clean_value(val):
    if pd.isna(val) or val is None:
        return None
    return val

def parse_boolean(val):
    """Safely converts various truthy/falsy string representations to actual booleans."""
    if pd.isna(val) or val is None:
        return None
    if isinstance(val, bool):
        return val
    if isinstance(val, (int, float)):
        return bool(val)  # 1 -> True, 0 -> False
    if isinstance(val, str):
        val_stripped = val.strip().upper()
        if val_stripped in ('TRUE', 'T', '1', 'YES'):
            return True
        # Explicitly including 'FASLE' to handle common source data typos
        if val_stripped in ('FALSE', 'F', '0', 'NO', 'FASLE'):
            return False
    return None

def parse_date(date_value, error_counter):
    if pd.isna(date_value) or date_value is None:
        if error_counter['count'] < MAX_DATE_ERRORS_TO_PRINT:
            print(f"\n  [Date Warning] Null/NaN: {date_value}")
            error_counter['count'] += 1
        return None
    try:
        date_str = str(date_value).strip()
        formats = ['%d-%m-%Y %H:%M', '%d-%m-%Y %H:%M:%S', '%Y-%m-%d %H:%M:%S', '%Y-%m-%dT%H:%M:%S.%fZ', '%Y-%m-%dT%H:%M:%S']
        for fmt in formats:
            try:
                return datetime.strptime(date_str, fmt)
            except ValueError:
                continue
        parsed = pd.to_datetime(date_str, dayfirst=True, errors='coerce')
        if pd.notna(parsed):
            return parsed.to_pydatetime()
        if error_counter['count'] < MAX_DATE_ERRORS_TO_PRINT:
            print(f"\n  [Date Warning] Failed to parse: '{date_str}'")
            error_counter['count'] += 1
        return None
    except Exception as e:
        if error_counter['count'] < MAX_DATE_ERRORS_TO_PRINT:
            print(f"\n  [Date Warning] Error parsing '{date_value}': {str(e)}")
            error_counter['count'] += 1
        return None

def build_slack_message(action_type: str, data: dict) -> str:
    if action_type == "success":
        return f"✅ *Flipkart Copy & Insert Completed*\n• *Date:* {data.get('date')}\n• *Details:* {data.get('details')}"
    else:
        return f"🚨 *Flipkart Copy & Insert Failed*\n• *Date:* {data.get('date')}\n• *Error:* ```{data.get('error')}```"

def send_slack(action_type: str, data: dict):
    try:
        # FIX: Check the boolean value directly
        if not SLACK_NOTIFICATION:
            return {"ok": True}
        
        # Bonus safety check: ensure credentials are actually loaded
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
        
        # Bonus: Catch HTTP-level errors (e.g., 401 Unauthorized, 403 Forbidden)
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
# STEP 1: CONVERT TO PARQUET
# ==========================================
def step1_convert_to_parquet() -> bool:
    print("\n" + "="*80)
    print(" STEP 1: CONVERTING CSV.GZ TO PARQUET")
    print("="*80)
    set_stage("copy_insert: converting CSV.GZ to parquet")
    
    # Use pathlib to guarantee clean paths without double slashes
    parquet_path_obj = Path(PARQUET_FILE_PATH)
    
    if parquet_path_obj.exists():
        print(f"✅ Parquet file already exists: {parquet_path_obj}")
        return True

    local_dir = Path(LOCAL_TEMP_DIR) / FOLDER_NAME
    local_dir.mkdir(parents=True, exist_ok=True)
    Path(PARQUET_DIR).mkdir(parents=True, exist_ok=True)

    root_dir_obj = Path(ROOT_DIR)
    if not root_dir_obj.exists():
        print(f"❌ Directory not found: {root_dir_obj}")
        return False

    gz_files = list(root_dir_obj.glob("*.csv.gz"))
    if not gz_files:
        print(f"❌ No .csv.gz files found in {root_dir_obj}")
        return False

    print(f"Copying {len(gz_files)} files to local disk...")
    for i, f in enumerate(gz_files, 1):
        dest = local_dir / f.name
        if not dest.exists():
            shutil.copy2(f, dest)
        if i % 10 == 0 or i == len(gz_files):
            print(f"  Copied {i}/{len(gz_files)}")

    # Convert to perfect forward-slash strings for DuckDB
    source_pattern = (local_dir / "*.csv.gz").as_posix()
    parquet_out = parquet_path_obj.as_posix()

    con = duckdb.connect()
    con.execute("PRAGMA threads=8;")
    # Reduced to 4GB to prevent system-level Out-Of-Memory crashes during large writes
    con.execute("PRAGMA memory_limit='4GB';") 

    select_query = f"""
        SELECT product_id, scraped_date, product_price, discount, number_of_ratings, avg_rating, is_sold_out,
            CASE WHEN json_valid(others) THEN COALESCE(json_extract_string(others, '$.delivery_tag'), json_extract_string(others, '$.delivery')) ELSE NULL END AS delivery_tag,
            CASE WHEN json_valid(others) THEN json_extract_string(others, '$.delivery') ELSE NULL END AS delivery,
            CASE WHEN json_valid(category_hierarchy) THEN json_extract_string(category_hierarchy, '$.l1') ELSE NULL END AS l1,
            CASE WHEN json_valid(category_hierarchy) THEN json_extract_string(category_hierarchy, '$.l2') ELSE NULL END AS l2,
            CASE WHEN json_valid(category_hierarchy) THEN json_extract_string(category_hierarchy, '$.l3') ELSE NULL END AS l3,
            CASE WHEN json_valid(category_hierarchy) THEN json_extract_string(category_hierarchy, '$.l4') ELSE NULL END AS l4,
            CASE WHEN json_valid(category_hierarchy) THEN json_extract_string(category_hierarchy, '$.l5') ELSE NULL END AS l5,
            CASE WHEN json_valid(category_hierarchy) THEN json_extract_string(category_hierarchy, '$.l6') ELSE NULL END AS l6,
            CASE WHEN json_valid(category_hierarchy) THEN json_extract_string(category_hierarchy, '$.l7') ELSE NULL END AS l7,
            CASE WHEN json_valid(others) THEN json_extract_string(others, '$.brand') ELSE NULL END AS brand,
            CASE WHEN json_valid(others) THEN json_extract_string(others, '$.Seller_List') ELSE NULL END AS seller_list,
            CASE WHEN json_valid(others) THEN json_extract_string(others, '$."User Coupon"') ELSE NULL END AS user_coupon,
            CASE WHEN json_valid(others) THEN json_extract_string(others, '$.Discount on MRP') ELSE NULL END AS discount_on_mrp,
            CASE WHEN json_valid(others) THEN json_extract_string(others, '$.Maximum Retail Price') ELSE NULL END AS maximum_retail_price,
            CASE WHEN json_valid(others) THEN json_extract_string(others, '$.platform_fee') ELSE NULL END AS platform_fee
        FROM read_csv('{source_pattern}', delim=';', all_varchar=true, union_by_name=true, ignore_errors=true, filename=false)
    """
    
    try:
        print("Exporting to PARQUET...")
        # Added ROW_GROUP_SIZE to flush to disk periodically, preventing RAM spikes
        copy_cmd = f"COPY ({select_query}) TO '{parquet_out}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000);"
        con.execute(copy_cmd)
        
        row_count = con.execute(f"SELECT COUNT(*) FROM read_parquet('{parquet_out}')").fetchone()[0]
        print(f"✅ [{FOLDER_NAME}] COMPLETE: {row_count} rows saved\n")
        set_results({"parquet_rows": row_count})
        return True
        
    except Exception as e:
        print(f"\n❌ DUCKDB EXPORT ERROR: {e}")
        
        # CRITICAL FIX: Delete the corrupted/empty parquet file so the next run doesn't skip Step 1
        if parquet_path_obj.exists():
            try:
                parquet_path_obj.unlink()
                print(f"🗑️ Cleaned up corrupted/empty parquet file: {parquet_out}")
            except Exception as clean_err:
                print(f"⚠️ Could not delete corrupted file: {clean_err}")

        print("\n💡 ATTEMPTING DIAGNOSTIC FALLBACK: Exporting raw CSV data without JSON extraction...")
        try:
            fallback_query = f"SELECT * FROM read_csv('{source_pattern}', delim=';', all_varchar=true, union_by_name=true, ignore_errors=true, filename=false)"
            con.execute(f"COPY ({fallback_query}) TO '{parquet_out}' (FORMAT PARQUET, COMPRESSION ZSTD, ROW_GROUP_SIZE 100000);")
            print("✅ Fallback succeeded! The issue is caused by the JSON extraction or specific column math. Check your JSON structure.")
            # Clean up diagnostic file
            if parquet_path_obj.exists():
                parquet_path_obj.unlink()
            return False # Stop pipeline so Step 2 doesn't crash looking for missing columns
        except Exception as fallback_e:
            print(f"❌ FALLBACK ALSO FAILED: {fallback_e}")
            print("This means your .csv.gz files might be corrupted, not actually gzipped, or have completely broken formatting.")
            # Clean up diagnostic file
            if parquet_path_obj.exists():
                try: parquet_path_obj.unlink()
                except: pass
            return False
    finally:
        con.close()
        
# ==========================================
# STEP 2 & 3: MONGODB INSERTS
# ==========================================
def process_brands_batch(batch, collection, date_error_counter) -> Tuple[int, int, int]:
    df_batch = batch.to_pandas()
    batch_documents = []
    for row in df_batch.itertuples(index=False):
        try:
            product_id = clean_value(getattr(row, 'product_id', None))
            brand = clean_value(getattr(row, 'brand', None))
            if not product_id or not brand:
                continue
            seller_list_raw = clean_value(getattr(row, 'seller_list', None))
            seller_list = json.loads(seller_list_raw) if isinstance(seller_list_raw, str) else (seller_list_raw if isinstance(seller_list_raw, dict) else {})
            
            doc = {
                '_id': ObjectId(), 'product_id': str(product_id), 'brand': str(brand),
                'scraped_date': parse_date(getattr(row, 'scraped_date', None), date_error_counter),
                'is_sold_out': parse_boolean(getattr(row, 'is_sold_out', None)),
                'product_price': clean_value(getattr(row, 'product_price', None)),
                'discount': clean_value(getattr(row, 'discount', None)),
                'number_of_ratings': clean_value(getattr(row, 'number_of_ratings', None)),
                'avg_rating': clean_value(getattr(row, 'avg_rating', None)),
                'delivery_tag': clean_value(getattr(row, 'delivery_tag', None)),
                'delivery': clean_value(getattr(row, 'delivery', None)),
                'l1': clean_value(getattr(row, 'l1', None)), 'l2': clean_value(getattr(row, 'l2', None)),
                'l3': clean_value(getattr(row, 'l3', None)), 'l4': clean_value(getattr(row, 'l4', None)),
                'seller_list': seller_list, 'created_at': datetime.now(timezone.utc), 'updated_at': datetime.now(timezone.utc)
            }
            batch_documents.append(doc)
        except Exception:
            continue
    
    inserted, skipped = 0, 0
    if batch_documents:
        for retries in range(MAX_RETRIES):
            try:
                collection.insert_many(batch_documents, ordered=False)
                inserted += len(batch_documents)
                break
            except errors.BulkWriteError as bwe:
                write_errors = bwe.details.get('writeErrors', [])
                duplicates = sum(1 for err in write_errors if err.get('code') == 11000)
                skipped += duplicates
                inserted += len(batch_documents) - len(write_errors)
                if duplicates == len(write_errors):
                    break
                time.sleep(1)
    n_rows = len(df_batch)
    del df_batch, batch_documents
    return n_rows, inserted, skipped

def step2_insert_brands() -> bool:
    print("\n" + "="*80)
    print(" STEP 2: INSERTING BRANDS INTO MONGODB")
    print("="*80)
    set_stage("copy_insert: inserting brands")
    if not os.path.exists(PARQUET_FILE_PATH): return False

    client = MongoClient(
        MONGO_URI,
        socketTimeoutMS=300000,
        connectTimeoutMS=300000,
        serverSelectionTimeoutMS=60000,
        maxPoolSize=50,
        minPoolSize=10,
        heartbeatFrequencyMS=30000,
        retryWrites=True
    )
    collection = client[DATABASE_NAME][BRANDS_COLLECTION]
    collection.create_index([('product_id', 1), ('brand', 1)], unique=True, name='unique_product_brand')
    
    total_rows, total_inserted, total_skipped = 0, 0, 0
    date_error_counter = {'count': 0}
    try:
        for batch_idx, batch in enumerate(pq.ParquetFile(PARQUET_FILE_PATH).iter_batches(batch_size=BATCH_SIZE)):
            rows, inserted, skipped = process_brands_batch(batch, collection, date_error_counter)
            total_rows += rows; total_inserted += inserted; total_skipped += skipped
            print(f"  Progress: {total_rows:,} rows | {total_inserted:,} inserted | {total_skipped:,} skipped", end='\r')
            if batch_idx % 10 == 0: gc.collect()
        print(f"\n✅ Brands Completed: {total_rows:,} rows | {total_inserted:,} inserted | {total_skipped:,} skipped")
        set_results({"brands_rows": total_rows, "brands_inserted": total_inserted, "brands_skipped": total_skipped})
        return True
    except Exception as e:
        print(f"\n❌ Critical error in Brands processing: {e}")
        return False
    finally:
        client.close()

def process_sellers_batch(batch, collection, date_error_counter) -> Tuple[int, int, int]:
    df_batch = batch.to_pandas()
    batch_documents = []
    for row in df_batch.itertuples(index=False):
        try:
            seller_list_raw = clean_value(getattr(row, 'seller_list', None))
            seller_list = json.loads(seller_list_raw) if isinstance(seller_list_raw, str) else (seller_list_raw if isinstance(seller_list_raw, dict) else {})
            base_data = {
                'product_id': clean_value(getattr(row, 'product_id', None)),
                'is_sold_out': parse_boolean(getattr(row, 'is_sold_out', None)),
                'scraped_date': parse_date(getattr(row, 'scraped_date', None), date_error_counter),
                'product_price': clean_value(getattr(row, 'product_price', None)),
                'discount': clean_value(getattr(row, 'discount', None)),
                'number_of_ratings': clean_value(getattr(row, 'number_of_ratings', None)),
                'avg_rating': clean_value(getattr(row, 'avg_rating', None)),
                'delivery_tag': clean_value(getattr(row, 'delivery_tag', None)),
                'delivery': clean_value(getattr(row, 'delivery', None)),
                'brand': clean_value(getattr(row, 'brand', None)),
                'l1': clean_value(getattr(row, 'l1', None)), 'l2': clean_value(getattr(row, 'l2', None)),
                'l3': clean_value(getattr(row, 'l3', None)), 'l4': clean_value(getattr(row, 'l4', None)),
                'created_at': datetime.now(timezone.utc), 'updated_at': datetime.now(timezone.utc)
            }
            if isinstance(seller_list, dict):
                for seller_id, seller_data in seller_list.items():
                    doc = base_data.copy()
                    doc['_id'] = ObjectId()
                    doc['seller_id'] = str(seller_id)
                    doc['seller_name'] = clean_value(seller_data.get('SellerName'))
                    doc['moq'] = clean_value(seller_data.get('MOQ'))
                    doc['price'] = clean_value(seller_data.get('price'))
                    doc['rating'] = clean_value(seller_data.get('rating'))
                    batch_documents.append(doc)
        except Exception:
            continue

    inserted, skipped = 0, 0
    if batch_documents:
        for retries in range(MAX_RETRIES):
            try:
                collection.insert_many(batch_documents, ordered=False)
                inserted += len(batch_documents)
                break
            except errors.BulkWriteError as bwe:
                write_errors = bwe.details.get('writeErrors', [])
                duplicates = sum(1 for err in write_errors if err.get('code') == 11000)
                skipped += duplicates
                inserted += len(batch_documents) - len(write_errors)
                if duplicates == len(write_errors):
                    break
                time.sleep(1)
    n_rows = len(df_batch)
    del df_batch, batch_documents
    return n_rows, inserted, skipped

def step3_insert_sellers() -> bool:
    print("\n" + "="*80)
    print(" STEP 3: INSERTING SELLERS INTO MONGODB")
    print("="*80)
    set_stage("copy_insert: inserting sellers")
    if not os.path.exists(PARQUET_FILE_PATH): 
        return False

    # Increased timeouts and added connection options
    client = MongoClient(
        MONGO_URI,
        socketTimeoutMS=300000,        
        connectTimeoutMS=300000,       
        serverSelectionTimeoutMS=60000, 
        maxPoolSize=50,                
        minPoolSize=10,
        maxIdleTimeMS=120000,
        waitQueueTimeoutMS=60000,
        heartbeatFrequencyMS=30000,   
        retryWrites=True,
        retryReads=True
    )
    
    collection = client[DATABASE_NAME][SELLERS_COLLECTION]
    collection.create_index([('product_id', 1), ('seller_id', 1), ('seller_name', 1)], unique=True, name='unique_product_seller')
    
    total_rows, total_inserted, total_skipped = 0, 0, 0
    date_error_counter = {'count': 0}
    
    # Test connection first
    try:
        client.admin.command('ping')
        print("✅ MongoDB connection established")
    except Exception as conn_err:
        print(f"❌ MongoDB connection failed: {conn_err}")
        client.close()
        return False
    
    try:
        parquet_file = pq.ParquetFile(PARQUET_FILE_PATH)
        total_batches = parquet_file.metadata.num_row_groups
        
        for batch_idx, batch in enumerate(parquet_file.iter_batches(batch_size=BATCH_SIZE)):
            # Retry logic for each batch
            for attempt in range(MAX_RETRIES):
                try:
                    rows, inserted, skipped = process_sellers_batch(batch, collection, date_error_counter)
                    total_rows += rows
                    total_inserted += inserted
                    total_skipped += skipped
                    print(f"  Progress: {total_rows:,} rows | {total_inserted:,} inserted | {total_skipped:,} skipped | Batch {batch_idx+1}/{total_batches}", end='\r')
                    break  # Success, exit retry loop
                except errors.NetworkTimeout as timeout_err:
                    if attempt < MAX_RETRIES - 1:
                        wait_time = (attempt + 1) * 30  # Exponential backoff: 30s, 60s, 90s
                        print(f"\n️  Timeout on batch {batch_idx+1}, retrying in {wait_time}s... (Attempt {attempt+1}/{MAX_RETRIES})")
                        time.sleep(wait_time)
                        # Reconnect if needed
                        try:
                            client.admin.command('ping')
                        except:
                            client.close()
                            client = MongoClient(MONGO_URI, socketTimeoutMS=300000, connectTimeoutMS=300000)
                            collection = client[DATABASE_NAME][SELLERS_COLLECTION]
                    else:
                        raise  # All retries exhausted
                except Exception as batch_err:
                    print(f"\n❌ Batch {batch_idx+1} error: {batch_err}")
                    if attempt < MAX_RETRIES - 1:
                        time.sleep(10)
                    else:
                        raise
            
            if batch_idx % 10 == 0: 
                gc.collect()
                
        print(f"\n✅ Sellers Completed: {total_rows:,} rows | {total_inserted:,} inserted | {total_skipped:,} skipped")
        set_results({"sellers_rows": total_rows, "sellers_inserted": total_inserted, "sellers_skipped": total_skipped})
        return True
        
    except Exception as e:
        print(f"\n❌ Critical error in Sellers processing: {e}")
        import traceback
        traceback.print_exc()
        return False
    finally:
        client.close()
        gc.collect()

# ==========================================
# MAIN EXECUTION
# ==========================================
def main():
    print("\n" + "#"*80)
    print(f"# FLIPKART COPY & INSERT PIPELINE | DATE: {TODAY_STR}")
    print("#"*80)
    
    if os.path.exists(LOCK_FILE_PATH):
        print(f"\n⚠️ Pipeline already executed successfully for today ({TODAY_STR}).")
        send_slack("success", {"date": SLACK_DATE_STR, "details": "Already processed today."})
        sys.exit(0)
    
    total_start = time.time()
    try:
        if not step1_convert_to_parquet():
            raise RuntimeError("Step 1 (Parquet Conversion) failed.")
        if not step2_insert_brands():
            raise RuntimeError("Step 2 (Brands Insertion) failed.")
        if not step3_insert_sellers():
            raise RuntimeError("Step 3 (Sellers Insertion) failed.")
        
        with open(LOCK_FILE_PATH, 'w') as f:
            f.write(f"Processed successfully at {datetime.now().isoformat()}")
        
        print("\n" + "="*80)
        print("🎉 COPY & INSERT COMPLETED SUCCESSFULLY!")
        print(f"⏱️  Total Execution Time: {time.time()-total_start:.1f}s")
        print("="*80)
        send_slack("success", {"date": SLACK_DATE_STR, "details": "Parquet, Brands, and Sellers updated successfully."})
        sys.exit(0)
        
    except Exception as e:
        add_error(f"copy_and_insert: {e}")
        print(f"\n❌ Pipeline Failed: {str(e)}")
        send_slack("error", {"date": SLACK_DATE_STR, "error": str(e)})
        sys.exit(1)

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⚠️ Pipeline terminated by user (Ctrl+C).")
        sys.exit(1)