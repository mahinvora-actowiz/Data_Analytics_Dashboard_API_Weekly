"""
etl_api.py
Background API for triggering Flipkart Rate Card ETL processes without timing out.
Uses MongoDB for shared state across multiple Uvicorn workers.
"""

import math
import os
import re
import uuid
import threading
import requests  # Added for Slack notifications
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import List, Optional, Dict, Any

import duckdb
import pandas as pd
from fastapi import APIRouter, HTTPException, Query, BackgroundTasks
from pydantic import BaseModel
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()

# ----------------------------
# Slack Configuration & Helper
# ----------------------------
SLACK_NOTIFICATION = os.getenv("SLACK_NOTIFICATION", "true").lower() == "true"
SLACK_BOT_TOKEN = os.getenv("SLACK_BOT_TOKEN")
SLACK_CHANNEL = os.getenv("SLACK_CHANNEL")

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
    message_text += f"• Job ID: {job_id}\n"  # Added for easier debugging/traceability
    
    if error:
        message_text += f"• Error: {error}"
    elif details:
        message_text += f"• Details:\n{details}"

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

etlRouter = APIRouter(prefix="/rate-card-etl", tags=["etl-jobs"])

# ----------------------------
# MongoDB Job Tracker
# ----------------------------
mongo_client = MongoClient(MONGO_URI)
db = mongo_client[MONGO_DB_NAME]
jobs_collection = db[MONGO_COLLECTION_NAME]

# Create an index on job_id for faster lookups
jobs_collection.create_index("job_id", unique=True)

class MongoJobTracker:
    def create_job(self, job_id: str, date_of_file: str):
        jobs_collection.update_one(
            {"date_of_file": date_of_file},
            {
                "$set": {
                    "job_id": job_id,
                    "date_of_file": date_of_file,
                    "qa_status": "pending",
                    "status": "queued",
                    "message": "Job is waiting to start...",
                    "started_at": None,
                    "completed_at": None,
                    "results": None,
                    "errors": [],
                    "updated_at": datetime.now(timezone.utc)
                },
                "$setOnInsert": {
                    "created_at": datetime.now(timezone.utc)
                },
                "$inc": {
                    "iteration_count": 1
                }
            },
            upsert=True
        )

    def update_job(self, job_id: str, **kwargs):
        """Generic update for non-status fields (e.g., progress messages) to avoid Slack spam."""
        kwargs["updated_at"] = datetime.now(timezone.utc)
        jobs_collection.update_one(
            {"job_id": job_id},
            {"$set": kwargs}
        )

    def update_job_state(self, job_id: str, status: str = None, qa_status: str = None, **kwargs):
        """
        Updates job state and sends a Slack notification ONLY if status or qa_status actually changes.
        """
        doc = self.get_job(job_id)
        if not doc:
            return
        
        old_status = doc.get("status")
        old_qa_status = doc.get("qa_status")
        date_of_file = doc.get("date_of_file", "Unknown Date")
        
        status_changed = status is not None and status != old_status
        qa_status_changed = qa_status is not None and qa_status != old_qa_status
        
        if status_changed or qa_status_changed:
            update_payload = {}
            if status_changed:
                update_payload["status"] = status
            if qa_status_changed:
                update_payload["qa_status"] = qa_status
            
            # Add any other provided fields (e.g., message, errors, results, started_at, completed_at)
            update_payload.update(kwargs)
            
            # Perform the database update
            self.update_job(job_id, **update_payload)
            
            # Build Slack notification details
            details = []
            if status_changed:
                details.append(f"• ETL Status: `{old_status}` ➔ `{status}`")
            if qa_status_changed:
                details.append(f"• QA Status: `{old_qa_status}` ➔ `{qa_status}`")
            if "message" in kwargs:
                details.append(f"• Message: {kwargs['message']}")
            
            title = "🚨 ETL Job Status Changed" if status_changed else "📋 QA Status Changed"
            if status_changed and qa_status_changed:
                title = "🚨 ETL & QA Status Changed"
                
            send_slack_notification(
                date_str=date_of_file,
                job_id=job_id,
                title=title,
                details="\n".join(details)
            )
        else:
            # No status change, just update other fields (like progress messages) without alerting
            if kwargs:
                self.update_job(job_id, **kwargs)

    def get_job(self, job_id: str):
        doc = jobs_collection.find_one({"job_id": job_id}, {"_id": 0})
        if doc:
            if doc.get("errors") is None:
                doc["errors"] = []
            
            # ✅ Backward compatibility: map target_date to date_of_file if it exists
            if "date_of_file" not in doc and "target_date" in doc:
                doc["date_of_file"] = doc.pop("target_date")
                
        return doc
    
    def get_job_by_date(self, date_of_file: str):
        doc = jobs_collection.find_one({"date_of_file": date_of_file}, {"_id": 0})
        if doc:
            if doc.get("errors") is None:
                doc["errors"] = []
            if "date_of_file" not in doc and "target_date" in doc:
                doc["date_of_file"] = doc.pop("target_date")
        return doc

    def get_or_create_job(self, date_of_file: str):
        """Return the job for a date, or create a placeholder 'pending' job if none exists."""
        doc = self.get_job_by_date(date_of_file)
        if doc:
            return doc

        now = datetime.now(timezone.utc)
        jobs_collection.update_one(
            {"date_of_file": date_of_file},
            {
                "$setOnInsert": {
                    "job_id": str(uuid.uuid4()),
                    "date_of_file": date_of_file,
                    "qa_status": "pending",
                    "status": "pending",
                    "message": "No ETL job found for this date.",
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

job_tracker = MongoJobTracker()

# ----------------------------
# Helpers
# ----------------------------
def parse_range(value) -> dict:
    original = None if pd.isna(value) else str(value).strip()
    if not original or " - " not in original:
        return {"min": None, "max": None, "original": original}
    def clean_num(part: str):
        part = part.strip().replace("₹", "").replace("kg", "").replace(",", "")
        try: return float(part)
        except ValueError: return None
    low_str, high_str = original.split(" - ", 1)
    return {"min": clean_num(low_str), "max": clean_num(high_str), "original": original}

def split_category(value) -> dict:
    if pd.isna(value): return {"l1": None, "l2": None}
    text = str(value)
    if "|" in text:
        l1, l2 = text.split("|", 1)
        return {"l1": l1.strip(), "l2": l2.strip()}
    return {"l1": text.strip(), "l2": None}

def clean_number(value):
    if pd.isna(value): return None
    if isinstance(value, (int, float)): return float(value)
    cleaned = re.sub(r"[₹,%]", "", str(value)).strip()
    try: return float(cleaned)
    except ValueError: return None

def get_file_path(target_date: datetime) -> Path:
    date_str_dash = target_date.strftime("%Y-%m-%d")
    return Path(BASE_NETWORK_PATH) / f"{FILE_PREFIX}_{date_str_dash}.xlsx"

def get_duckdb_path(target_date: datetime, prefix: str) -> Path:
    date_str_underscore = target_date.strftime("%Y%m%d")
    return BASE_DUCKDB_PATH / f"{prefix}_{date_str_underscore}.duckdb"

# ----------------------------
# DataFrame Builders
# ----------------------------
def build_commission_df(df: pd.DataFrame, uploaded_at) -> pd.DataFrame:
    parsed = df.get("Order Item Value", pd.Series([None] * len(df))).apply(parse_range)
    parsed_category = df.get("category_name", pd.Series([None] * len(df))).apply(split_category)
    return pd.DataFrame({
        "keyword": df.get("keyword"), "l1_category": parsed_category.apply(lambda r: r["l1"]),
        "l2_category": parsed_category.apply(lambda r: r["l2"]), "Order Item Value": parsed.apply(lambda r: r["original"]),
        "_lo": parsed.apply(lambda r: r["min"]), "_hi": parsed.apply(lambda r: r["max"]),
        "Fee charged": df.get("Fee charged", pd.Series([None] * len(df))).apply(clean_number),
        "scraped_date": df.get("scraped_date"), "Date": df.get("Date"), "_uploaded_at": uploaded_at,
    })

def build_fixed_fee_df(df: pd.DataFrame, uploaded_at) -> pd.DataFrame:
    parsed = df.get("Order Item Value", pd.Series([None] * len(df))).apply(parse_range)
    parsed_category = df.get("category_name", pd.Series([None] * len(df))).apply(split_category)
    return pd.DataFrame({
        "keyword": df.get("keyword"), "l1_category": parsed_category.apply(lambda r: r["l1"]),
        "l2_category": parsed_category.apply(lambda r: r["l2"]), "seller tier": df.get("seller tier"),
        "Order Item Value": parsed.apply(lambda r: r["original"]), "_lo": parsed.apply(lambda r: r["min"]),
        "_hi": parsed.apply(lambda r: r["max"]), "Fee charged": df.get("Fee charged", pd.Series([None] * len(df))).apply(clean_number),
        "_uploaded_at": uploaded_at,
    })

def build_reverse_shipping_df(df: pd.DataFrame, uploaded_at) -> pd.DataFrame:
    parsed_weight = df.get("Weight slabs", pd.Series([None] * len(df))).apply(parse_range)
    parsed_price = df.get("Price", pd.Series([None] * len(df))).apply(parse_range)
    parsed_category = df.get("category_name", pd.Series([None] * len(df))).apply(split_category)
    weight_col = df.get("Weight", pd.Series([None] * len(df)))
    return pd.DataFrame({
        "keyword": df.get("keyword"), "l1_category": parsed_category.apply(lambda r: r["l1"]),
        "l2_category": parsed_category.apply(lambda r: r["l2"]), "Weight slabs": parsed_weight.apply(lambda r: r["original"]),
        "Weight": weight_col.apply(lambda v: None if pd.isna(v) else str(v).strip()), "Price": parsed_price.apply(lambda r: r["original"]),
        "_lo": parsed_price.apply(lambda r: r["min"]), "_hi": parsed_price.apply(lambda r: r["max"]),
        "Local": df.get("Local", pd.Series([None] * len(df))).apply(clean_number),
        "Zonal": df.get("Zonal", pd.Series([None] * len(df))).apply(clean_number),
        "National": df.get("National", pd.Series([None] * len(df))).apply(clean_number), "_uploaded_at": uploaded_at,
    })

SHEETS_CONFIG = {
    "Commission": {"duckdb_prefix": "commission", "df_builder": build_commission_df},
    "Fixed Fee": {"duckdb_prefix": "fixed_fee", "df_builder": build_fixed_fee_df},
    "Reverse Shipping Fee": {"duckdb_prefix": "reverse_shipping_fee", "df_builder": build_reverse_shipping_df},
}

def write_duckdb(df: pd.DataFrame, file_path: Path) -> int:
    file_path.parent.mkdir(parents=True, exist_ok=True)
    if file_path.exists():
        file_path.unlink()
    con = duckdb.connect(str(file_path))
    try:
        con.register("df_tmp", df)
        con.execute("CREATE TABLE data AS SELECT * FROM df_tmp")
        return con.execute("SELECT COUNT(*) FROM data").fetchone()[0]
    finally:
        con.close()

# ----------------------------
# Background Worker Logic
# ----------------------------
def run_etl_background(job_id: str, target_date_str: str):
    """This runs in the background, safely away from the HTTP request cycle."""
    try:
        # ✅ Triggers Slack alert: queued -> running
        job_tracker.update_job_state(
            job_id, 
            status="running", 
            message="Processing started...", 
            started_at=datetime.now(timezone.utc).isoformat()
        )
        
        target_date = datetime.strptime(target_date_str, "%Y-%m-%d")
        file_path = get_file_path(target_date)
        
        if not file_path.exists():
            print(f"Excel file not found for selected date: {file_path}")
            # ✅ Triggers Slack alert: running -> failed
            job_tracker.update_job_state(
                job_id, 
                status="failed", 
                message=f"Critical failure: Excel file not found for {target_date_str}", 
                completed_at=datetime.now(timezone.utc).isoformat()
            )
            return

        uploaded_at = datetime.now(timezone.utc)
        results = {}
        errors = []

        for sheet_name, config in SHEETS_CONFIG.items():
            try:
                # ✅ Silent update: No status change, so NO Slack alert (prevents spam)
                job_tracker.update_job(job_id, message=f"Processing sheet: {sheet_name}...")
                
                df = pd.read_excel(file_path, sheet_name=sheet_name, engine="openpyxl")
                out_df = config["df_builder"](df, uploaded_at)
                duckdb_path = get_duckdb_path(target_date, config["duckdb_prefix"])
                count = write_duckdb(out_df, duckdb_path)
                results[sheet_name] = count
            except Exception as e:
                error_msg = f"Failed processing '{sheet_name}': {str(e)}"
                errors.append(error_msg)

        if errors:
            # ✅ Triggers Slack alert: running -> failed
            job_tracker.update_job_state(
                job_id, 
                status="failed", 
                message="Completed with errors", 
                errors=errors, 
                completed_at=datetime.now(timezone.utc).isoformat()
            )
        else:
            # ✅ Triggers Slack alert: running -> completed
            job_tracker.update_job_state(
                job_id, 
                status="completed", 
                message="ETL completed successfully!", 
                results=results, 
                completed_at=datetime.now(timezone.utc).isoformat()
            )

    except Exception as e:
        # ✅ Triggers Slack alert: running -> failed (critical)
        job_tracker.update_job_state(
            job_id, 
            status="failed", 
            message=f"Critical failure: {str(e)}", 
            completed_at=datetime.now(timezone.utc).isoformat()
        )


# ----------------------------
# API Endpoints
# ----------------------------
class TriggerResponse(BaseModel):
    job_id: str
    date_of_file: str
    qa_status: str
    status: str
    message: str

class StatusResponse(BaseModel):
    job_id: str
    date_of_file: str
    qa_status: str
    status: str
    message: str
    started_at: Optional[str] = None
    completed_at: Optional[str] = None
    results: Optional[dict] = None
    errors: Optional[list] = None

class QAStatusResponse(BaseModel):
    job_id: str
    date_of_file: str
    qa_status: str
    etl_status: str
    message: Optional[str] = None

class QAStatusListItem(BaseModel):
    date_of_file: str
    qa_status: str
    etl_status: str
    job_id: str

class QAStatusListResponse(BaseModel):
    total: int
    page: int
    limit: int
    total_pages: int
    items: List[QAStatusListItem]

@etlRouter.get("/trigger", response_model=TriggerResponse)
async def trigger_etl(
    background_tasks: BackgroundTasks,
    target_date: Optional[str] = Query(None, description="YYYY-MM-DD. Defaults to yesterday.")
):
    if target_date:
        try:
            target_date_dt = datetime.strptime(target_date, "%Y-%m-%d")
        except ValueError:
            raise HTTPException(status_code=400, detail="Invalid date format. Use YYYY-MM-DD")
    else:
        target_date_dt = datetime.now() - timedelta(days=1)
        target_date = target_date_dt.strftime("%Y-%m-%d")

    file_path = get_file_path(target_date_dt)
    if not file_path.exists():
        print(f"Excel file not found for selected date: {file_path}")
        raise HTTPException(
            status_code=404, 
            detail=f"Excel file not found for selected date: {target_date}."
        )

    job_id = str(uuid.uuid4())
    job_tracker.create_job(job_id, target_date)
    
    background_tasks.add_task(run_etl_background, job_id, target_date)

    return TriggerResponse(
        job_id=job_id,
        date_of_file=target_date,
        qa_status="pending",
        status="queued",
        message="ETL job has been queued. Use the job_id to check status."
    )

@etlRouter.get("/status/{job_id}", response_model=StatusResponse)
async def get_etl_status(job_id: str):
    job = job_tracker.get_job(job_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job ID not found.")
    
    return StatusResponse(**job)

@etlRouter.patch("/qa-status/{date_of_file}")
async def update_qa_status_by_date(
    date_of_file: str,
    status: str = Query("done", description="New QA status (e.g., 'done', 'pending', 'failed')")
):
    job = job_tracker.get_job_by_date(date_of_file)
    if not job:
        raise HTTPException(status_code=404, detail=f"No job found for date {date_of_file}")
    
    # ✅ Triggers Slack alert ONLY if qa_status actually changes
    job_tracker.update_job_state(job["job_id"], qa_status=status, message=f"QA status manually updated to '{status}'")
    
    return {
        "job_id": job["job_id"],
        "date_of_file": date_of_file,
        "qa_status": status,
        "message": f"QA status for {date_of_file} successfully updated to '{status}'."
    }

@etlRouter.get("/check-qa-status/{date_of_file}", response_model=QAStatusResponse)
async def get_qa_status_by_date(date_of_file: str):
    try:
        datetime.strptime(date_of_file, "%Y-%m-%d")
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid date format. Use YYYY-MM-DD")

    job = job_tracker.get_or_create_job(date_of_file)

    return QAStatusResponse(
        job_id=job["job_id"],
        date_of_file=job["date_of_file"],
        qa_status=job.get("qa_status", "pending"),
        etl_status=job.get("status", "pending"),
        message=job.get("message"),
    )

@etlRouter.get("/qa-status", response_model=QAStatusListResponse)
async def list_all_qa_statuses(
    qa_status: Optional[str] = Query(None, description="Filter by qa_status (e.g., 'done', 'pending', 'failed')"),
    page: int = Query(1, ge=1, description="Page number (starts at 1)"),
    limit: int = Query(20, ge=1, le=100, description="Items per page (max 100)"),
):
    query_filter = {}
    if qa_status:
        query_filter["qa_status"] = qa_status

    total = jobs_collection.count_documents(query_filter)
    total_pages = max(1, math.ceil(total / limit))
    skip = (page - 1) * limit

    cursor = jobs_collection.find(
        query_filter,
        {"_id": 0, "date_of_file": 1, "qa_status": 1, "status": 1, "job_id": 1}
    ).sort([("date_of_file", -1)]).skip(skip).limit(limit)  

    items = [
        QAStatusListItem(
            date_of_file=doc.get("date_of_file") or doc.get("target_date", "unknown"),
            qa_status=doc.get("qa_status", "pending"),
            etl_status=doc.get("status", "unknown"),
            job_id=doc.get("job_id", ""),
        )
        for doc in cursor
    ]

    return QAStatusListResponse(
        total=total,
        page=page,
        limit=limit,
        total_pages=total_pages,
        items=items,
    )