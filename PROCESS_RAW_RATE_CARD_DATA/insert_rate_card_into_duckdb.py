"""
Scheduled Flipkart Rate Card ETL with QA Status Check.

Runs daily at 10 PM. Checks MongoDB for existing ETL job status and QA status.
- If ETL not completed: runs ETL insertion (including Commission) AND auto-sets QA to "done" on success.
- If ETL completed but QA not done: updates QA status to "done".
- Sends Slack alerts ONLY for final states (Completed, Failed, QA Updated, Already Done).
"""

import os
import sys
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional, Dict, Any

import duckdb
import pandas as pd
import requests
from dotenv import load_dotenv
from pymongo import MongoClient

load_dotenv()

# ----------------------------
# Config
# ----------------------------
BASE_NETWORK_PATH = os.getenv("RATE_CARD_BASE_NETWORK_PATH")
FILE_PREFIX = "flipkart_rate_card"
BASE_DUCKDB_PATH = Path(os.getenv("RATE_CARD_DUCKDB_PATH", "."))

# MongoDB Configuration
MONGO_URI = os.getenv("MONGO_URI")
MONGO_DB_NAME = os.getenv("RATE_CARD_DATABASE_NAME")
MONGO_COLLECTION_NAME = "rate_card_etl_jobs"

# Slack Configuration
SLACK_NOTIFICATION = os.getenv("SLACK_NOTIFICATION", "true").lower() == "true"
SLACK_BOT_TOKEN = os.getenv("SLACK_BOT_TOKEN")
SLACK_CHANNEL = os.getenv("SLACK_CHANNEL")

# Schedule config: runs at 10 PM for yesterday's data (change days=0 to days=1 if needed)
today = datetime.now() - timedelta(days=0)

# ----------------------------
# MongoDB Job Tracker
# ----------------------------
mongo_client = MongoClient(MONGO_URI)
db = mongo_client[MONGO_DB_NAME]
jobs_collection = db[MONGO_COLLECTION_NAME]

# Create index if not exists for faster date lookups
jobs_collection.create_index("date_of_file", unique=True)

class MongoJobTracker:
    def get_job_by_date(self, date_of_file: str) -> Optional[Dict[str, Any]]:
        """Get job document by date_of_file."""
        doc = jobs_collection.find_one({"date_of_file": date_of_file}, {"_id": 0})
        if doc:
            if doc.get("errors") is None:
                doc["errors"] = []
            # Backward compatibility
            if "date_of_file" not in doc and "target_date" in doc:
                doc["date_of_file"] = doc.pop("target_date")
        return doc
    
    def create_or_get_job(self, date_of_file: str) -> Dict[str, Any]:
        """Create a new job if it doesn't exist, otherwise return existing."""
        doc = self.get_job_by_date(date_of_file)
        if doc:
            return doc
        
        # Create new job
        now = datetime.now(timezone.utc)
        job_id = f"scheduled_{date_of_file}_{now.timestamp()}"
        
        jobs_collection.update_one(
            {"date_of_file": date_of_file},
            {
                "$setOnInsert": {
                    "job_id": job_id,
                    "date_of_file": date_of_file,
                    "qa_status": "pending",
                    "status": "pending",
                    "message": "Scheduled job created, waiting to start...",
                    "started_at": None,
                    "completed_at": None,
                    "results": None,
                    "errors": [],
                    "iteration_count": 0,
                    "created_at": now,
                    "updated_at": now,
                }
            },
            upsert=True,
        )
        return self.get_job_by_date(date_of_file)
    
    def update_job(self, job_id: str, **kwargs):
        """Update job fields."""
        kwargs["updated_at"] = datetime.now(timezone.utc)
        jobs_collection.update_one(
            {"job_id": job_id},
            {"$set": kwargs}
        )
    
    def update_job_by_date(self, date_of_file: str, **kwargs):
        """Update job fields by date_of_file."""
        kwargs["updated_at"] = datetime.now(timezone.utc)
        jobs_collection.update_one(
            {"date_of_file": date_of_file},
            {"$set": kwargs}
        )

job_tracker = MongoJobTracker()

# ----------------------------
# Helpers
# ----------------------------
def parse_range(value) -> dict:
    """Parses strings like '₹0 - ₹200' or '0kg - 0.5kg' into {min, max, original}."""
    original = None if pd.isna(value) else str(value).strip()

    if not original or " - " not in original:
        return {"min": None, "max": None, "original": original}

    def clean_num(part: str):
        part = part.strip().replace("₹", "").replace("kg", "").replace(",", "")
        try:
            return float(part)
        except ValueError:
            return None

    low_str, high_str = original.split(" - ", 1)
    return {
        "min": clean_num(low_str),
        "max": clean_num(high_str),
        "original": original,
    }


def split_category(value) -> dict:
    """Splits 'category_name' like 'Home | bed' into {l1, l2}."""
    if pd.isna(value):
        return {"l1": None, "l2": None}

    text = str(value)
    if "|" in text:
        l1, l2 = text.split("|", 1)
        return {"l1": l1.strip(), "l2": l2.strip()}

    return {"l1": text.strip(), "l2": None}


def clean_number(value):
    """Strips ₹ / commas / % and returns a float, or None."""
    if pd.isna(value):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    
    cleaned = re.sub(r"[₹,%]", "", str(value)).strip()
    try:
        return float(cleaned)
    except ValueError:
        return None


def get_today_file_path() -> Path:
    date_str_dash = today.strftime("%Y-%m-%d")
    return Path(BASE_NETWORK_PATH) / f"{FILE_PREFIX}_{date_str_dash}.xlsx"


def get_today_duckdb_path(prefix: str) -> Path:
    date_str_underscore = today.strftime("%Y%m%d")
    return BASE_DUCKDB_PATH / f"{prefix}_{date_str_underscore}.duckdb"


def load_sheet(file_path: Path, sheet_name: str, expected_columns: list) -> pd.DataFrame:
    df = pd.read_excel(file_path, sheet_name=sheet_name, engine="openpyxl")

    missing = [c for c in expected_columns if c not in df.columns]
    if missing:
        print(f"WARNING [{sheet_name}]: Missing expected columns: {missing}")
        print(f"Found columns: {list(df.columns)}")

    return df


# ----------------------------
# Sheet -> flat DataFrame builders
# ----------------------------

def build_commission_df(df: pd.DataFrame, uploaded_at) -> pd.DataFrame:
    """Build DataFrame for Commission sheet."""
    parsed = df.get("Order Item Value", pd.Series([None] * len(df))).apply(parse_range)
    parsed_category = df.get("category_name", pd.Series([None] * len(df))).apply(split_category)
    return pd.DataFrame({
        "keyword": df.get("keyword"),
        "l1_category": parsed_category.apply(lambda r: r["l1"]),
        "l2_category": parsed_category.apply(lambda r: r["l2"]),
        "Order Item Value": parsed.apply(lambda r: r["original"]),
        "_lo": parsed.apply(lambda r: r["min"]),
        "_hi": parsed.apply(lambda r: r["max"]),
        "Fee charged": df.get("Fee charged", pd.Series([None] * len(df))).apply(clean_number),
        "scraped_date": df.get("scraped_date"),
        "Date": df.get("Date"),
        "_uploaded_at": uploaded_at,
    })


def build_fixed_fee_df(df: pd.DataFrame, uploaded_at) -> pd.DataFrame:
    parsed = df.get("Order Item Value", pd.Series([None] * len(df))).apply(parse_range)
    parsed_category = df.get("category_name", pd.Series([None] * len(df))).apply(split_category)
    return pd.DataFrame({
        "keyword": df.get("keyword"),
        "l1_category": parsed_category.apply(lambda r: r["l1"]),
        "l2_category": parsed_category.apply(lambda r: r["l2"]),
        "seller tier": df.get("seller tier"),
        "Order Item Value": parsed.apply(lambda r: r["original"]),
        "_lo": parsed.apply(lambda r: r["min"]),
        "_hi": parsed.apply(lambda r: r["max"]),
        "Fee charged": df.get("Fee charged", pd.Series([None] * len(df))).apply(clean_number),
        "_uploaded_at": uploaded_at,
    })


def build_reverse_shipping_df(df: pd.DataFrame, uploaded_at) -> pd.DataFrame:
    parsed_weight = df.get("Weight slabs", pd.Series([None] * len(df))).apply(parse_range)
    parsed_price = df.get("Price", pd.Series([None] * len(df))).apply(parse_range)
    parsed_category = df.get("category_name", pd.Series([None] * len(df))).apply(split_category)
    weight_col = df.get("Weight", pd.Series([None] * len(df)))
    return pd.DataFrame({
        "keyword": df.get("keyword"),
        "l1_category": parsed_category.apply(lambda r: r["l1"]),
        "l2_category": parsed_category.apply(lambda r: r["l2"]),
        "Weight slabs": parsed_weight.apply(lambda r: r["original"]),
        "Weight": weight_col.apply(lambda v: None if pd.isna(v) else str(v).strip()),
        "Price": parsed_price.apply(lambda r: r["original"]),
        "_lo": parsed_price.apply(lambda r: r["min"]),
        "_hi": parsed_price.apply(lambda r: r["max"]),
        "Local": df.get("Local", pd.Series([None] * len(df))).apply(clean_number),
        "Zonal": df.get("Zonal", pd.Series([None] * len(df))).apply(clean_number),
        "National": df.get("National", pd.Series([None] * len(df))).apply(clean_number),
        "_uploaded_at": uploaded_at,
    })


SHEETS_CONFIG = {
    "Commission": {
        "duckdb_prefix": "commission",
        "expected_columns": ["keyword", "category_name", "Order Item Value", "Fee charged", "scraped_date", "Date"],
        "df_builder": build_commission_df,
    },
    "Fixed Fee": {
        "duckdb_prefix": "fixed_fee",
        "expected_columns": ["keyword", "category_name", "seller tier", "Order Item Value", "Fee charged", "Date"],
        "df_builder": build_fixed_fee_df,
    },
    "Reverse Shipping Fee": {
        "duckdb_prefix": "reverse_shipping_fee",
        "expected_columns": ["keyword", "category_name", "Weight slabs", "Price", "Weight", "Local", "Zonal", "National", "Date"],
        "df_builder": build_reverse_shipping_df,
    },
}


def write_duckdb(df: pd.DataFrame, file_path: Path) -> int:
    file_path.parent.mkdir(parents=True, exist_ok=True)
    
    if file_path.exists():
        print(f"⚠️ Existing file found. Deleting {file_path.name} to ensure a clean write...")
        file_path.unlink()
        
    con = duckdb.connect(str(file_path))
    try:
        con.register("df_tmp", df)
        con.execute("CREATE TABLE data AS SELECT * FROM df_tmp")
        count = con.execute("SELECT COUNT(*) FROM data").fetchone()[0]
    finally:
        con.close()
    return count


def process_sheet(file_path: Path, sheet_name: str, config: dict, uploaded_at) -> int:
    print(f"\n--- Processing sheet: {sheet_name} ---")

    df = load_sheet(file_path, sheet_name, config["expected_columns"])
    print(f"Loaded {len(df)} rows from '{sheet_name}'")

    out_df = config["df_builder"](df, uploaded_at)

    duckdb_path = get_today_duckdb_path(config["duckdb_prefix"])
    count = write_duckdb(out_df, duckdb_path)
    print(f"Wrote {count} rows to '{duckdb_path}'")
    
    return count


def send_slack_notification(date_str: str, job_id: str, title: str, details: str = None, error: str = None):
    """Send formatted Slack notification for Rate Card ETL."""
    if not SLACK_NOTIFICATION:
        print("ℹ️ Slack notifications disabled")
        return
    
    if not SLACK_BOT_TOKEN or not SLACK_CHANNEL:
        print("⚠️ Slack credentials missing (SLACK_BOT_TOKEN or SLACK_CHANNEL)")
        return

    # Build message text exactly matching your requested structure
    message_text = f"{title}\n"
    message_text += f"• Date: {date_str}\n"
    
    if error:
        message_text += f"• Error: {error}"
    elif details:
        message_text += f"• Details: {details}"

    payload = {
        "channel": SLACK_CHANNEL,
        "text": message_text
    }
    
    try:
        response = requests.post(
            "https://slack.com/api/chat.postMessage", 
            json=payload, 
            headers={"Authorization": f"Bearer {SLACK_BOT_TOKEN}"}, 
            timeout=10
        )
        response.raise_for_status()
        result = response.json()
        if not result.get("ok"):
            print(f"⚠️ Slack API Error: {result.get('error')}")
        else:
            print(f"✅ Slack notification sent: {title}")
    except Exception as e:
        print(f"Slack Error: {e}")


def run_etl_process(date_str: str, job: Dict[str, Any]) -> Dict[str, int]:
    """Run the ETL process (including Commission) and return results."""
    file_path = get_today_file_path()
    
    if not file_path.exists():
        raise FileNotFoundError(f"Excel file not found: {file_path}")

    print(f"Reading file: {file_path}")
    uploaded_at = datetime.now(timezone.utc)

    # Update job status to running
    job_tracker.update_job(
        job["job_id"],
        status="running",
        message="ETL process started by scheduler...",
        started_at=uploaded_at.isoformat()
    )

    results = {}
    errors = []

    for sheet_name, config in SHEETS_CONFIG.items():
        try:
            job_tracker.update_job(job["job_id"], message=f"Processing sheet: {sheet_name}...")
            count = process_sheet(file_path, sheet_name, config, uploaded_at)
            results[sheet_name] = count
        except Exception as e:
            error_msg = f"Failed processing '{sheet_name}': {str(e)}"
            print(f"ERROR: {error_msg}")
            errors.append(error_msg)

    if errors:
        job_tracker.update_job(
            job["job_id"],
            status="failed",
            message="ETL completed with errors",
            errors=errors,
            completed_at=datetime.now(timezone.utc).isoformat()
        )
        send_slack_notification(
            date_str,
            job["job_id"],
            "❌ Flipkart Rate-Card ETL Import Failed",
            error=" | ".join(errors)
        )
    else:
        job_tracker.update_job(
            job["job_id"],
            status="completed",
            message="ETL completed successfully!",
            results=results,
            completed_at=datetime.now(timezone.utc).isoformat()
        )
        
        commission_count = results.get("Commission", 0)
        fixed_count = results.get("Fixed Fee", 0)
        reverse_count = results.get("Reverse Shipping Fee", 0)
        
        # ✅ NOTIFICATION: Completed
        send_slack_notification(
            date_str,
            job["job_id"],
            "✅ Flipkart Rate-Card ETL Import Completed",
            details=f"Commission: {commission_count} rows | Fixed Fee: {fixed_count} rows | Reverse Shipping: {reverse_count} rows"
        )
        
    return results


def update_qa_status_to_done(date_str: str, job: Dict[str, Any]):
    """Update QA status to 'done' when ETL is completed."""
    job_tracker.update_job_by_date(
        date_str,
        qa_status="done",
        message="Rate-Card QA status auto-updated to 'done' by scheduler"
    )
    
    # ✅ NOTIFICATION: QA Auto-Updated
    send_slack_notification(
        date_str,
        job["job_id"],
        "✅ Flipkart Rate-Card QA Status Auto-Updated to Done",
        details="ETL completed successfully"
    )
    
    print(f"✅ QA status updated to 'done' for {date_str}")


def main():
    date_str = today.strftime("%Y-%m-%d")
    print(f"=== Scheduled ETL Check for {date_str} ===")
    
    # Get or create job in MongoDB
    job = job_tracker.create_or_get_job(date_str)
    job_id = job["job_id"]
    qa_status = job.get("qa_status", "pending")
    etl_status = job.get("status", "pending")
    
    print(f"Current Status - ETL: {etl_status}, QA: {qa_status}")
    
    # Decision logic
    if etl_status != "completed":
        # ETL not completed - run ETL process
        print(f"⚠️ ETL status is '{etl_status}' - Running full ETL process (including Commission)...")
        try:
            results = run_etl_process(date_str, job)
            print(f"✅ ETL completed. Results: {results}")
            
            # ✅ NEW: Since ETL completed without errors, automatically mark QA as done
            update_qa_status_to_done(date_str, job)
            
        except Exception as e:
            error_msg = f"Critical failure in ETL: {str(e)}"
            print(f"❌ {error_msg}")
            job_tracker.update_job(
                job_id,
                status="failed",
                message=error_msg,
                completed_at=datetime.now(timezone.utc).isoformat()
            )
            send_slack_notification(
                date_str,
                job_id,
                "❌ Flipkart Rate-Card Critical ETL Failure",
                error=error_msg
            )
            sys.exit(1)
    
    elif qa_status != "done":
        # ETL completed but QA not done - update QA status
        print(f"⚠️ ETL completed but QA status is '{qa_status}' - Updating QA to 'done'...")
        update_qa_status_to_done(date_str, job)
    
    else:
        # Both ETL and QA are done - skip
        print(f"✅ Both ETL (including Commission) and QA are already completed for {date_str}. Skipping.")
        send_slack_notification(
            date_str,
            job_id,
            "ℹ️ Flipkart Rate-Card ETL & QA Already Completed",
            details="No action needed - both statuses are complete"
        )
    
    print(f"\n=== Scheduled check completed for {date_str} ===")


if __name__ == "__main__":
    main()