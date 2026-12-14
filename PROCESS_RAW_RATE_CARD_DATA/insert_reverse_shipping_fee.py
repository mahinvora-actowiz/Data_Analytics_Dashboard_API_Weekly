"""
insert_reverse_shipping_fee.py
--------------------------------
Reads the output of compare_reverse_shipping_fee.py
(reverse_shipping_fee_<today>_<yesterday>.xlsx) and inserts one MongoDB
document per row into a dated collection, in the exact shape
reverse_shipping_fee_dashboard.py expects:

{
  "_id": ObjectId("..."),
  "l1_category": "3D Camera in Cameras",
  "l2_category": "Cameras and Accessories | three_d_camera",
  "weight_slab": "0.5kg - 1kg",
  "weight": "Every +0.5kg",
  "price_today":     {"min": 0, "max": 500, "original": "₹0 - ₹500"},
  "local_fee_today": 0,
  "zonal_fee_today": 0,
  "national_fee_today": 0,
  "price_yesterday": {"min": 0, "max": 1000, "original": "₹0 - ₹1000"},
  "local_fee_yesterday": 0,
  "zonal_fee_yesterday": 0,
  "national_fee_yesterday": 0,
  "local_difference": 0,
  "zonal_difference": 0,
  "national_difference": 0,
  "variance": false,
  "range_source": "Both",
  "_uploaded_at": ISODate("2026-08-01T00:00:00Z")
}

Collection naming matches the dashboard router:
    reverse_shipping_fee_<today YYYYMMDD>_<yesterday YYYYMMDD>
e.g. reverse_shipping_fee_20260801_20260731

Credentials
-----------
MONGO_URI and MONGO_DB_NAME are read from environment variables / a .env
file next to this script (see .env.example). They are NOT hardcoded here
- if you're reading this after copying credentials into the code again,
move them back out to .env.

Usage
-----
    python insert_reverse_shipping_fee.py \\
        --input reverse_shipping_fee_2026-08-01_2026-07-31.xlsx \\
        --today-date 2026-08-01 \\
        --yesterday-date 2026-07-31

    # replace an existing collection instead of appending to it
    python insert_reverse_shipping_fee.py \\
        --input reverse_shipping_fee_2026-08-01_2026-07-31.xlsx \\
        --today-date 2026-08-01 \\
        --yesterday-date 2026-07-31 \\
        --drop-existing

Dependencies:
    pip install pymongo pandas openpyxl python-dotenv
"""

import os
import re
import argparse
from datetime import datetime, timezone

import pandas as pd
from pymongo import MongoClient, ASCENDING
from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------
MONGO_URI = os.getenv("MONGO_URI")
MONGO_DB_NAME = os.getenv("MONGO_DB_NAME", "Rate-Card-Dashboard")

COLLECTION_PREFIX = "reverse_shipping_fee"
BATCH_SIZE = 2000

# Columns exactly as produced by compare_reverse_shipping_fee.py
COL_L1 = "L1 Category"
COL_L2 = "L2 Category"
COL_WEIGHT_SLAB = "Weight slabs"
COL_WEIGHT = "Weight"
COL_PRICE_TODAY = "Price_Today (INR)"
COL_LOCAL_TODAY = "Local_Today (INR)"
COL_ZONAL_TODAY = "Zonal_Today (INR)"
COL_NATIONAL_TODAY = "National_Today (INR)"
COL_PRICE_YESTERDAY = "Price_Yesterday (INR)"
COL_LOCAL_YESTERDAY = "Local_Yesterday (INR)"
COL_ZONAL_YESTERDAY = "Zonal_Yesterday (INR)"
COL_NATIONAL_YESTERDAY = "National_Yesterday (INR)"
COL_LOCAL_DIFF = "Local Difference"
COL_ZONAL_DIFF = "Zonal Difference"
COL_NATIONAL_DIFF = "National Difference"
COL_VARIANCE = "Variance"
COL_RANGE_SOURCE = "Range Source"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def parse_price_range(s):
    """'₹0 - ₹500' -> {'min': 0.0, 'max': 500.0, 'original': '₹0 - ₹500'}
    Falls back to min/max None for non-numeric labels (e.g. 'Free')."""
    original = "" if pd.isna(s) else str(s).strip()
    if not original:
        return {"min": None, "max": None, "original": None}

    nums = [
        float(x.replace(",", ""))
        for x in re.findall(r"[\d,]+(?:\.\d+)?", original.replace("₹", ""))
    ]
    if len(nums) >= 2:
        return {"min": nums[0], "max": nums[1], "original": original}
    return {"min": None, "max": None, "original": original}


def clean_number(val):
    """NaN/blank -> None, otherwise float. Keeps whole numbers as ints for
    a cleaner Mongo document (0 instead of 0.0), matching the sample schema."""
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return int(f) if f == int(f) else f


def clean_variance(val):
    """True/False -> bool. Blank/"" (no coverage in either file for that
    row) -> None, since it's genuinely unknown rather than "unchanged"."""
    if val is True or val is False:
        return bool(val)
    if val is None:
        return None
    if isinstance(val, float) and pd.isna(val):
        return None
    if isinstance(val, str):
        s = val.strip().lower()
        if s == "":
            return None
        if s == "true":
            return True
        if s == "false":
            return False
    return None


def clean_str(val):
    if val is None or (isinstance(val, float) and pd.isna(val)):
        return None
    s = str(val).strip()
    return s if s else None


# ---------------------------------------------------------------------------
# Build documents
# ---------------------------------------------------------------------------
def build_documents(df, source_file):
    uploaded_at = datetime.now(timezone.utc)
    docs = []

    for _, row in df.iterrows():
        docs.append(
            {
                "l1_category": clean_str(row.get(COL_L1)),
                "l2_category": clean_str(row.get(COL_L2)),
                "weight_slab": clean_str(row.get(COL_WEIGHT_SLAB)),
                "weight": clean_str(row.get(COL_WEIGHT)),

                "price_today": parse_price_range(row.get(COL_PRICE_TODAY)),
                "local_fee_today": clean_number(row.get(COL_LOCAL_TODAY)),
                "zonal_fee_today": clean_number(row.get(COL_ZONAL_TODAY)),
                "national_fee_today": clean_number(row.get(COL_NATIONAL_TODAY)),

                "price_yesterday": parse_price_range(row.get(COL_PRICE_YESTERDAY)),
                "local_fee_yesterday": clean_number(row.get(COL_LOCAL_YESTERDAY)),
                "zonal_fee_yesterday": clean_number(row.get(COL_ZONAL_YESTERDAY)),
                "national_fee_yesterday": clean_number(row.get(COL_NATIONAL_YESTERDAY)),

                "local_difference": clean_number(row.get(COL_LOCAL_DIFF)),
                "zonal_difference": clean_number(row.get(COL_ZONAL_DIFF)),
                "national_difference": clean_number(row.get(COL_NATIONAL_DIFF)),

                "variance": clean_variance(row.get(COL_VARIANCE)),
                "range_source": clean_str(row.get(COL_RANGE_SOURCE)),

                "_uploaded_at": uploaded_at
            }
        )
    return docs


def ensure_indexes(collection):
    collection.create_index([("l1_category", ASCENDING)])
    collection.create_index([("l2_category", ASCENDING)])
    collection.create_index([("weight_slab", ASCENDING)])
    collection.create_index([("price_today.original", ASCENDING)])
    collection.create_index([("variance", ASCENDING)])


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    if not MONGO_URI:
        raise SystemExit(
            "MONGO_URI is not set. Add it to your .env file (see .env.example)."
        )

    parser = argparse.ArgumentParser(description="Insert reverse shipping fee comparison rows into MongoDB")
    parser.add_argument("--input", default="reverse_shipping_fee_comparison.xlsx",
                         help="Path to the comparison xlsx produced by compare_reverse_shipping_fee.py")
    parser.add_argument("--sheet-name", default=None,
                         help="Sheet name to read (defaults to the first/only sheet)")
    parser.add_argument("--today-date", required=True,
                         help="YYYY-MM-DD, the 'Today' date used in the comparison (e.g. 2026-08-01)")
    parser.add_argument("--yesterday-date", required=True,
                         help="YYYY-MM-DD, the 'Yesterday' date used in the comparison (e.g. 2026-07-31)")
    parser.add_argument("--drop-existing", action="store_true",
                         help="Drop the target collection before inserting (default: append)")
    args = parser.parse_args()

    try:
        today_d = datetime.strptime(args.today_date, "%Y-%m-%d").date()
        yesterday_d = datetime.strptime(args.yesterday_date, "%Y-%m-%d").date()
    except ValueError:
        raise SystemExit("--today-date / --yesterday-date must be YYYY-MM-DD")

    collection_name = f"{COLLECTION_PREFIX}_{today_d.strftime('%Y%m%d')}_{yesterday_d.strftime('%Y%m%d')}"

    if not os.path.exists(args.input):
        raise SystemExit(f"Input file not found: {args.input}")

    print(f"Loading: {args.input}")
    df = pd.read_excel(args.input, sheet_name=args.sheet_name) if args.sheet_name else pd.read_excel(args.input)
    df.columns = [str(c).strip() for c in df.columns]

    required_cols = [
        COL_L1, COL_L2, COL_WEIGHT_SLAB, COL_WEIGHT,
        COL_PRICE_TODAY, COL_LOCAL_TODAY, COL_ZONAL_TODAY, COL_NATIONAL_TODAY,
        COL_PRICE_YESTERDAY, COL_LOCAL_YESTERDAY, COL_ZONAL_YESTERDAY, COL_NATIONAL_YESTERDAY,
        COL_LOCAL_DIFF, COL_ZONAL_DIFF, COL_NATIONAL_DIFF, COL_VARIANCE, COL_RANGE_SOURCE,
    ]
    missing = [c for c in required_cols if c not in df.columns]
    if missing:
        raise SystemExit(f"Input file is missing expected columns: {missing}")

    docs = build_documents(df, source_file=os.path.basename(args.input))
    print(f"Built {len(docs)} documents")

    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB_NAME]
    collection = db[collection_name]

    if args.drop_existing:
        print(f"Dropping existing collection: {collection_name}")
        collection.drop()

    inserted = 0
    for i in range(0, len(docs), BATCH_SIZE):
        batch = docs[i : i + BATCH_SIZE]
        collection.insert_many(batch, ordered=False)
        inserted += len(batch)
        print(f"  inserted {inserted}/{len(docs)}")

    ensure_indexes(collection)

    print(f"\nDone. {inserted} documents inserted into "
          f"{MONGO_DB_NAME}.{collection_name}")

    client.close()

if __name__ == "__main__":
    main()