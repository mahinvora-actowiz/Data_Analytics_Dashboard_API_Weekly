import os
from datetime import datetime, timedelta

from dotenv import load_dotenv
from fastapi import APIRouter, FastAPI
from pymongo import MongoClient
from typing import Optional

load_dotenv()

# ==========================================
# CONFIGURATION
# ==========================================
MONGO_URI = os.getenv("MONGO_URI")
MONGO_DB  = os.getenv("RATE_CARD_DATABASE_NAME")

client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
db = client[MONGO_DB]

offers_router = APIRouter(prefix="/offers", tags=["offers"])

STATUSES = ["Ongoing", "Paused", "Upcoming"]

# Reusable SUM expression for 'User opted count' (safe for string/null values)
USER_OPTED_SUM = {"$sum": {"$convert": {
    "input": "$User opted count", "to": "double",
    "onError": 0, "onNull": 0}}}


# ==========================================
# HELPERS
# ==========================================
def get_days(start_date: Optional[str], end_date: Optional[str]):
    """All days from start to end (inclusive). Defaults to last 7 days."""
    end   = datetime.strptime(end_date, "%Y-%m-%d") if end_date else datetime.now()
    start = datetime.strptime(start_date, "%Y-%m-%d") if start_date else end - timedelta(days=6)

    days = []
    d = start
    while d <= end:
        days.append({
            "display": d.strftime("%m-%d-%Y"),
            "collection": f"flipkart_offers_{d.strftime('%Y%m%d')}"
        })
        d += timedelta(days=1)
    return days


def get_snapshot_stats(collection_name: str) -> dict:
    """One aggregation per day: status totals + discount-type user opted sums per status."""
    pipeline = [{
        "$facet": {
            # SUM of 'User opted count' grouped by Status
            "status_totals": [
                {"$group": {"_id": "$Status", "total": USER_OPTED_SUM}}
            ],
            # SUM of 'User opted count' grouped by Status + Discount Type
            "discount_by_status": [
                {"$match": {"Discount Type": {"$nin": [None, ""]}}},
                # {"$group": {
                #     "_id": {"status": "$Status", "dt": "$Discount Type"},
                #     "user_opted": USER_OPTED_SUM}}
                {"$group": {
                    "_id": {"status": "$Status", "dt": "$Discount Type"},
                    "cnt": {"$sum": 1}}}
            ]
        }
    }]
    return list(db[collection_name].aggregate(pipeline))[0]


# ==========================================
# ENDPOINT
# ==========================================
@offers_router.get("/pivot")
def get_pivot(
    start_date: Optional[str] = None,  
    end_date: Optional[str] = None,    
):
    days = get_days(start_date, end_date)
    existing = set(db.list_collection_names())

    status_totals = {s: {} for s in STATUSES}
    status_totals["Grand Total"] = {}
    discount_counts = {s: {} for s in STATUSES}
    missing_dates = []

    for day in days:
        dkey = day["display"]

        # ❌ No collection for this day -> mark as null (no data)
        if day["collection"] not in existing:
            missing_dates.append(dkey)
            for st in STATUSES:
                status_totals[st][dkey] = None
            status_totals["Grand Total"][dkey] = None
            continue

        stats = get_snapshot_stats(day["collection"])

        # --- Status totals + Grand Total ---
        grand = 0
        for row in stats["status_totals"]:
            st  = row["_id"] or "Unknown"
            val = int(row["total"])
            status_totals.setdefault(st, {})[dkey] = val
            grand += val
        for st in STATUSES:
            status_totals[st].setdefault(dkey, 0)
        status_totals["Grand Total"][dkey] = grand

        # --- Discount Type wise user opted counts per status ---
        for row in stats["discount_by_status"]:
            st = row["_id"]["status"] or "Unknown"
            dt = row["_id"]["dt"]
            discount_counts.setdefault(st, {}).setdefault(dt, {})[dkey] = int(row["cnt"])

    return {
        "dates": [d["display"] for d in days],
        "missing_dates": missing_dates,
        "status_totals": status_totals,
        "discount_type_counts": discount_counts,
    }

app = FastAPI(title="Flipkart Offers API")
app.include_router(offers_router)