"""
Insert today's Flipkart rate card data into MongoDB in a structured document
format (today-only fields, no yesterday/comparison fields).

Runs daily (e.g. via Windows Task Scheduler .bat). Reads two sheets from
today's workbook and inserts each into its own date-stamped collection:

    "Fixed Fee" sheet            -> fixed_fee_{YYYY_MM_DD}
    "Reverse Shipping Fee" sheet -> reverse_shipping_fee_{YYYY_MM_DD}

File expected at: {BASE_NETWORK_PATH}\\flipkart_rate_card_{YYYY-MM-DD}.xlsx

Fixed Fee document shape:
{
    l1_category: "Bed in Bedroom Furniture",
    l2_category: "Home and Office Furniture | bed",
    seller_tier: "bronze",
    order_item_value_today: {min: 0, max: 200, original: "₹0 - ₹200"},
    fee_charged_today: 23,
    _uploaded_at: <datetime>
}

Reverse Shipping Fee document shape:
{
    l1_category: "Bed in Bedroom Furniture",
    l2_category: "Home and Office Furniture | bed",
    weight_slab_today: {min: 0, max: 0.5, original: "0kg - 0.5kg"},
    price_range_today: {min: 0, max: 10000000, original: "₹0 - ₹10000000"},
    weight_label: "For 0kg",
    local_fee_today: 109,
    zonal_fee_today: 129,
    national_fee_today: 165,
    _uploaded_at: <datetime>
}
"""

import os
import re
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()

# ----------------------------
# Config - EDIT THESE
# ----------------------------
BASE_NETWORK_PATH = os.getenv("RATE_CARD_BASE_NETWORK_PATH")
FILE_PREFIX = "flipkart_rate_card"

MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = os.getenv("RATE_CARD_DATABASE_NAME")

today = datetime.now() - timedelta(days=13)

# ----------------------------
# Helpers
# ----------------------------
def parse_range(value) -> dict:
    """
    Parses strings like "₹0 - ₹200" or "0kg - 0.5kg" into
    {min, max, original}. Falls back to {None, None, original} if
    it can't be parsed (e.g. malformed cell).
    """
    original = None if pd.isna(value) else str(value).strip()

    if not original or " - " not in original:
        return {"min": None, "max": None, "original": original}

    def clean_num(part: str):
        part = part.strip().replace("₹", "").replace("kg", "").replace(",", "")
        try:
            num = float(part)
            return int(num) if num.is_integer() else num
        except ValueError:
            return None

    low_str, high_str = original.split(" - ", 1)
    return {
        "min": clean_num(low_str),
        "max": clean_num(high_str),
        "original": original,
    }


def clean_number(value):
    """Strips ₹ / commas and returns an int/float, or None."""
    if pd.isna(value):
        return None
    if isinstance(value, (int, float)):
        return value
    cleaned = re.sub(r"[₹,]", "", str(value)).strip()
    try:
        num = float(cleaned)
        return int(num) if num.is_integer() else num
    except ValueError:
        return None


def get_today_file_path() -> Path:
    date_str_dash = today.strftime("%Y-%m-%d")  # for filename: 2026-07-31
    return Path(BASE_NETWORK_PATH) / f"{FILE_PREFIX}_{date_str_dash}.xlsx"


def get_today_collection_name(prefix: str) -> str:
    date_str_underscore = today.strftime("%Y%m%d")  # for collection: 2026_07_31
    return f"{prefix}_{date_str_underscore}"


def load_sheet(file_path: Path, sheet_name: str, expected_columns: list) -> pd.DataFrame:
    df = pd.read_excel(file_path, sheet_name=sheet_name, engine="openpyxl")

    missing = [c for c in expected_columns if c not in df.columns]
    if missing:
        print(f"WARNING [{sheet_name}]: Missing expected columns: {missing}")
        print(f"Found columns: {list(df.columns)}")

    return df


# ----------------------------
# Document builders
# ----------------------------
def build_fixed_fee_doc(row, uploaded_at) -> dict:
    return {
        "l1_category": row.get("keyword"),
        "l2_category": row.get("category_name"),
        "seller_tier": row.get("seller tier"),
        "order_item_value_today": parse_range(row.get("Order Item Value")),
        "fee_charged_today": clean_number(row.get("Fee charged")),
        "_uploaded_at": uploaded_at,
    }


def build_reverse_shipping_doc(row, uploaded_at) -> dict:
    return {
        "l1_category": row.get("keyword"),
        "l2_category": row.get("category_name"),
        "weight_slab_today": parse_range(row.get("Weight slabs")),
        "price_range_today": parse_range(row.get("Price")),
        "weight_label": None if pd.isna(row.get("Weight")) else str(row.get("Weight")).strip(),
        "local_fee_today": clean_number(row.get("Local")),
        "zonal_fee_today": clean_number(row.get("Zonal")),
        "national_fee_today": clean_number(row.get("National")),
        "_uploaded_at": uploaded_at,
    }


SHEETS_CONFIG = {
    "Fixed Fee": {
        "collection_prefix": "fixed_fee",
        "expected_columns": [
            "keyword",
            "category_name",
            "seller tier",
            "Order Item Value",
            "Fee charged",
            "Date",
        ],
        "doc_builder": build_fixed_fee_doc,
    },
    "Reverse Shipping Fee": {
        "collection_prefix": "reverse_shipping_fee",
        "expected_columns": [
            "keyword",
            "category_name",
            "Weight slabs",
            "Price",
            "Weight",
            "Local",
            "Zonal",
            "National",
            "Date",
        ],
        "doc_builder": build_reverse_shipping_doc,
    },
}


def insert_into_mongo(records: list, collection_name: str):
    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]
    collection = db[collection_name]

    if not records:
        print(f"No records to insert into '{collection_name}'.")
        client.close()
        return

    result = collection.insert_many(records)
    print(f"Inserted {len(result.inserted_ids)} documents into "
          f"'{DB_NAME}.{collection_name}'")

    client.close()


def process_sheet(file_path: Path, sheet_name: str, config: dict, uploaded_at):
    print(f"\n--- Processing sheet: {sheet_name} ---")

    df = load_sheet(file_path, sheet_name, config["expected_columns"])
    print(f"Loaded {len(df)} rows from '{sheet_name}'")

    doc_builder = config["doc_builder"]
    records = [doc_builder(row, uploaded_at) for _, row in df.iterrows()]

    collection_name = get_today_collection_name(config["collection_prefix"])
    insert_into_mongo(records, collection_name)


def main():
    file_path = get_today_file_path()

    if not file_path.exists():
        print(f"File not found for today: {file_path}")
        sys.exit(1)

    print(f"Reading file: {file_path}")
    uploaded_at = datetime.now(timezone.utc)

    for sheet_name, config in SHEETS_CONFIG.items():
        try:
            process_sheet(file_path, sheet_name, config, uploaded_at)
        except Exception as e:
            print(f"ERROR processing sheet '{sheet_name}': {e}")


if __name__ == "__main__":
    main()