import os
import time
import gc
import sys
import json
import requests
from datetime import datetime, timezone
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

# ==========================================
# CONFIGURATION
# ==========================================
TODAY_STR = datetime.now().strftime("%Y%m%d")
SLACK_DATE_STR = datetime.now().strftime("%Y-%m-%d")

PARQUET_DIR = os.getenv("PARQUET_DIR")

MONGO_URI = os.getenv("MONGO_URI")
DATABASE_NAME = os.getenv("DATABASE_NAME")
BRANDS_COLLECTION = "Brands_Master_Updated"
SELLERS_COLLECTION = "Sellers_Master_Updated"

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
        return f"✅ *Flipkart Parquet to MongoDB Completed*\n• *Date:* {data.get('date')}\n• *Details:* {data.get('details')}"
    else:
        return f"🚨 *Flipkart Parquet to MongoDB Failed*\n• *Date:* {data.get('date')}\n• *Error:* ```{data.get('error')}```"

def send_slack(action_type: str, data: dict):
    try:
        if not SLACK_NOTIFICATION:
            return {"ok": True}
        payload = {"channel": SLACK_CHANNEL, "text": build_slack_message(action_type, data)}
        response = requests.post(
            "https://slack.com/api/chat.postMessage", 
            json=payload, 
            headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"}, 
            timeout=10
        )
        result = response.json()
        if not result.get("ok"):
            print(f"⚠️ Slack API Error: {result.get('error')}")
        return result
    except Exception as error:
        print(f"Slack Notification Error: {error}")
        return {"ok": False}

# ==========================================
# STEP 1: INSERT BRANDS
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
                '_id': ObjectId(), 
                'product_id': str(product_id), 
                'brand': str(brand),
                'is_sold_out': parse_boolean(getattr(row, 'is_sold_out', None)), # <-- ADDED
                'scraped_date': parse_date(getattr(row, 'scraped_date', None), date_error_counter),
                'product_price': clean_value(getattr(row, 'product_price', None)),
                'discount': clean_value(getattr(row, 'discount', None)),
                'number_of_ratings': clean_value(getattr(row, 'number_of_ratings', None)),
                'avg_rating': clean_value(getattr(row, 'avg_rating', None)),
                'delivery_tag': clean_value(getattr(row, 'delivery_tag', None)),
                'l1': clean_value(getattr(row, 'l1', None)), 
                'l2': clean_value(getattr(row, 'l2', None)),
                'l3': clean_value(getattr(row, 'l3', None)), 
                'l4': clean_value(getattr(row, 'l4', None)),
                'seller_list': seller_list, 
                'created_at': datetime.now(timezone.utc), 
                'updated_at': datetime.now(timezone.utc)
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
    
    rows_processed = len(df_batch)
    del df_batch, batch_documents
    return rows_processed, inserted, skipped

def step1_insert_brands(parquet_file_path: Path) -> bool:
    print("\n" + "="*80)
    print(f" STEP 1: INSERTING BRANDS FROM {parquet_file_path.name}")
    print("="*80)
    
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
        for batch_idx, batch in enumerate(pq.ParquetFile(parquet_file_path).iter_batches(batch_size=BATCH_SIZE)):
            rows, inserted, skipped = process_brands_batch(batch, collection, date_error_counter)
            total_rows += rows
            total_inserted += inserted
            total_skipped += skipped
            print(f"  Progress: {total_rows:,} rows | {total_inserted:,} inserted | {total_skipped:,} skipped", end='\r')
            if batch_idx % 10 == 0: 
                gc.collect()
        print(f"\n✅ Brands Completed: {total_rows:,} rows | {total_inserted:,} inserted | {total_skipped:,} skipped")
        return True
    except Exception as e:
        print(f"\n❌ Critical error in Brands processing: {e}")
        return False
    finally:
        client.close()

# ==========================================
# STEP 2: INSERT SELLERS
# ==========================================
def process_sellers_batch(batch, collection, date_error_counter) -> Tuple[int, int, int]:
    df_batch = batch.to_pandas()
    batch_documents = []
    for row in df_batch.itertuples(index=False):
        try:
            seller_list_raw = clean_value(getattr(row, 'seller_list', None))
            seller_list = json.loads(seller_list_raw) if isinstance(seller_list_raw, str) else (seller_list_raw if isinstance(seller_list_raw, dict) else {})
            
            base_data = {
                'product_id': clean_value(getattr(row, 'product_id', None)),
                'is_sold_out': parse_boolean(getattr(row, 'is_sold_out', None)), # <-- ADDED
                'scraped_date': parse_date(getattr(row, 'scraped_date', None), date_error_counter),
                'product_price': clean_value(getattr(row, 'product_price', None)),
                'discount': clean_value(getattr(row, 'discount', None)),
                'number_of_ratings': clean_value(getattr(row, 'number_of_ratings', None)),
                'avg_rating': clean_value(getattr(row, 'avg_rating', None)),
                'delivery_tag': clean_value(getattr(row, 'delivery_tag', None)),
                'brand': clean_value(getattr(row, 'brand', None)),
                'l1': clean_value(getattr(row, 'l1', None)), 
                'l2': clean_value(getattr(row, 'l2', None)),
                'l3': clean_value(getattr(row, 'l3', None)), 
                'l4': clean_value(getattr(row, 'l4', None)),
                'created_at': datetime.now(timezone.utc), 
                'updated_at': datetime.now(timezone.utc)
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
                
    rows_processed = len(df_batch)
    del df_batch, batch_documents
    return rows_processed, inserted, skipped

def step2_insert_sellers(parquet_file_path: Path) -> bool:
    print("\n" + "="*80)
    print(f" STEP 2: INSERTING SELLERS FROM {parquet_file_path.name}")
    print("="*80)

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
    
    try:
        client.admin.command('ping')
        print("✅ MongoDB connection established")
    except Exception as conn_err:
        print(f"❌ MongoDB connection failed: {conn_err}")
        client.close()
        return False
    
    try:
        parquet_file = pq.ParquetFile(parquet_file_path)
        total_batches = parquet_file.metadata.num_row_groups
        
        for batch_idx, batch in enumerate(parquet_file.iter_batches(batch_size=BATCH_SIZE)):
            for attempt in range(MAX_RETRIES):
                try:
                    rows, inserted, skipped = process_sellers_batch(batch, collection, date_error_counter)
                    total_rows += rows
                    total_inserted += inserted
                    total_skipped += skipped
                    print(f"  Progress: {total_rows:,} rows | {total_inserted:,} inserted | {total_skipped:,} skipped | Batch {batch_idx+1}/{total_batches}", end='\r')
                    break
                except errors.NetworkTimeout as timeout_err:
                    if attempt < MAX_RETRIES - 1:
                        wait_time = (attempt + 1) * 30
                        print(f"\n⚠️ Timeout on batch {batch_idx+1}, retrying in {wait_time}s... (Attempt {attempt+1}/{MAX_RETRIES})")
                        time.sleep(wait_time)
                        try:
                            client.admin.command('ping')
                        except:
                            client.close()
                            client = MongoClient(MONGO_URI, socketTimeoutMS=300000, connectTimeoutMS=300000)
                            collection = client[DATABASE_NAME][SELLERS_COLLECTION]
                    else:
                        raise
                except Exception as batch_err:
                    print(f"\n❌ Batch {batch_idx+1} error: {batch_err}")
                    if attempt < MAX_RETRIES - 1:
                        time.sleep(10)
                    else:
                        raise
            
            if batch_idx % 10 == 0: 
                gc.collect()
                
        print(f"\n✅ Sellers Completed: {total_rows:,} rows | {total_inserted:,} inserted | {total_skipped:,} skipped")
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
    print("# FLIPKART PARQUET TO MONGODB PIPELINE")
    print("#"*80)
    
    parquet_dir = Path(PARQUET_DIR)
    if not parquet_dir.exists():
        print(f"❌ Parquet directory not found: {parquet_dir}")
        sys.exit(1)
        
    parquet_files = sorted(list(parquet_dir.glob("20260731.parquet")))
    if not parquet_files:
        print(f"❌ No .parquet files found in {parquet_dir}")
        sys.exit(1)
        
    print(f"Found {len(parquet_files)} Parquet file(s) to process.\n")
    
    total_start = time.time()
    success_count = 0
    
    for p_file in parquet_files:
        lock_file = p_file.with_suffix('.processed.lock')
        
        if lock_file.exists():
            print(f"⚠️ Skipping {p_file.name} (already processed, lock file exists)")
            success_count += 1
            continue
            
        print(f"\n{'='*80}")
        print(f" PROCESSING: {p_file.name}")
        print(f"{'='*80}")
        
        try:
            if not step1_insert_brands(p_file):
                print(f"❌ Step 1 (Brands) failed for {p_file.name}. Skipping to next file.")
                continue
                
            if not step2_insert_sellers(p_file):
                print(f"❌ Step 2 (Sellers) failed for {p_file.name}. Skipping to next file.")
                continue
            
            # Create lock file upon successful completion of both steps
            with open(lock_file, 'w', encoding='utf-8') as f:
                f.write(f"Processed successfully at {datetime.now().isoformat()}")
            
            print(f"\n✅ Successfully completed {p_file.name}")
            success_count += 1
            
        except Exception as e:
            print(f"\n❌ Pipeline Failed for {p_file.name}: {str(e)}")
            # send_slack("error", {"date": SLACK_DATE_STR, "error": f"Failed on {p_file.name}: {str(e)}"})
            
    print("\n" + "="*80)
    print(f"🎉 PIPELINE COMPLETED! Processed {success_count}/{len(parquet_files)} files successfully.")
    print(f"⏱️ Total Execution Time: {time.time()-total_start:.1f}s")
    print("="*80)
    
    if success_count == len(parquet_files):
        # send_slack("success", {"date": SLACK_DATE_STR, "details": f"All {len(parquet_files)} Parquet files processed successfully."})
        sys.exit(0)
    else:
        # send_slack("error", {"date": SLACK_DATE_STR, "error": f"Only {success_count}/{len(parquet_files)} files processed successfully. Check logs."})
        sys.exit(1)

if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\n\n⚠️ Pipeline terminated by user (Ctrl+C).")
        sys.exit(1)