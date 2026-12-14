"""
import_flipkart_offers.py
--------------------------------
Reads Flipkart offer Excel files and loads them into MongoDB.
Runs daily via scheduler.
"""

import sys
import os
from datetime import datetime, timedelta
import requests
import pandas as pd
from pymongo import MongoClient
from dotenv import load_dotenv

load_dotenv()

# ------------------------------------------------------------------
# CONFIG
# ------------------------------------------------------------------
MONGO_URI = os.getenv("MONGO_URI")
DB_NAME = os.getenv("RATE_CARD_DATABASE_NAME")
OFFERS_BASE_NETWORK_PATH = os.getenv("OFFERS_BASE_NETWORK_PATH")

SLACK_NOTIFICATION = os.getenv("SLACK_NOTIFICATION", "true").lower() == "true"
SLACK_BOT_TOKEN = os.getenv("SLACK_BOT_TOKEN")
SLACK_CHANNEL = os.getenv("SLACK_CHANNEL")

COLUMN_MAP = {
    "Offer_type": "Offer_type",
    "Campaign": "Campaign",
    "Status": "Status",
    "Offer Title": "Offer Title",
    "Offer ID": "Offer ID",
    "Discount Type": "Discount Type",
    "Discount": "Discount",
    "Starts On": "Starts On",
    "Ends On": "Ends On",
    "User opted count": "User opted count",
}

CONVERT_IST_TO_UTC = True
IST_OFFSET = timedelta(hours=5, minutes=30)
REPLACE_EXISTING_COLLECTION = True


def default_date():
    """Default run uses yesterday's date."""
    return datetime.now().date() - timedelta(days=0)


def parse_date_arg(value):
    """Parse CLI date in YYYY-MM-DD format."""
    try:
        return datetime.strptime(value.strip(), "%Y-%m-%d").date()
    except ValueError:
        sys.exit(
            f"ERROR: Invalid date '{value}'. "
            f"Expected format: YYYY-MM-DD, example: 2026-08-01"
        )


def date_range(start_date, end_date):
    """Generate dates from start_date to end_date inclusive."""
    current_date = start_date
    while current_date <= end_date:
        yield current_date
        current_date += timedelta(days=1)


def normalize_base_path(path):
    return os.path.normpath(path.strip().strip('"').strip("'"))


def get_base_path():
    """Read and validate OFFERS_BASE_NETWORK_PATH."""
    if not OFFERS_BASE_NETWORK_PATH:
        raise ValueError(
            "OFFERS_BASE_NETWORK_PATH is not set. Add it to your .env file."
        )

    base_path = normalize_base_path(OFFERS_BASE_NETWORK_PATH)

    if not os.path.isdir(base_path):
        raise FileNotFoundError(
            f"OFFERS_BASE_NETWORK_PATH is not reachable or is not a directory: "
            f"{base_path}"
        )

    return base_path


def get_input_path_for_date(base_path, date_str):
    """Return Excel file path for a given date."""
    compact_date = date_str.replace("-", "")

    candidates = [
        os.path.join(base_path, f"flipkart_offers_extracted_{date_str}.xlsx"),
        os.path.join(base_path, f"flipkart_offers_extracted_{compact_date}.xlsx"),
    ]

    for path in candidates:
        if os.path.exists(path):
            return path

    raise FileNotFoundError(
        "No matching Excel file found. Tried:\n" + "\n".join(candidates)
    )


def to_utc(value):
    """Convert Excel/date value to Python datetime."""
    if value is None:
        return None

    try:
        if pd.isna(value):
            return None
    except TypeError:
        pass

    value_str = str(value).strip()
    if not value_str:
        return None

    dt = pd.to_datetime(value_str, errors="coerce")

    if pd.isna(dt):
        return None

    dt = dt.to_pydatetime()

    if CONVERT_IST_TO_UTC:
        dt = dt - IST_OFFSET

    return dt


def clean(value):
    """Convert blank/NaN values to empty string."""
    try:
        if pd.isna(value):
            return ""
    except TypeError:
        pass

    return str(value).strip()


def load_rows(path):
    """Load Excel rows and convert them into MongoDB documents."""
    df = pd.read_excel(path, dtype=str)
    df = df.rename(columns=COLUMN_MAP)

    required = list(COLUMN_MAP.values())
    missing = [c for c in required if c not in df.columns]

    if missing:
        raise ValueError(
            f"Excel file is missing expected column(s): {missing}"
        )

    docs = []

    for _, row in df.iterrows():
        if row.isna().all():
            continue

        starts_on = to_utc(row.get("Starts On"))
        ends_on = to_utc(row.get("Ends On"))

        opted_raw = row.get("User opted count")

        try:
            if pd.notna(opted_raw) and str(opted_raw).strip():
                opted_count = int(float(str(opted_raw).strip()))
            else:
                opted_count = 0
        except (ValueError, TypeError):
            opted_count = 0

        docs.append(
            {
                "Offer_type": clean(row.get("Offer_type")),
                "Campaign": clean(row.get("Campaign")),
                "Status": clean(row.get("Status")),
                "Offer Title": clean(row.get("Offer Title")),
                "Offer ID": clean(row.get("Offer ID")),
                "Discount Type": clean(row.get("Discount Type")),
                "Discount": clean(row.get("Discount")),
                "Starts On": starts_on,
                "Ends On": ends_on,
                "User opted count": opted_count,
            }
        )

    return docs


def import_date(db, base_path, date_obj):
    """Import one date."""
    date_str = date_obj.strftime("%Y-%m-%d")
    collection_date_str = date_obj.strftime("%Y%m%d")
    coll_name = f"flipkart_offers_{collection_date_str}"

    input_path = get_input_path_for_date(base_path, date_str)

    print(f"Processing date  : {date_str}")
    print(f"Input file       : {input_path}")
    print(f"Target collection: {coll_name}")

    docs = load_rows(input_path)
    print(f"Rows parsed      : {len(docs)}")

    if not docs:
        print("Skipping — no valid rows found.")
        return False, 0

    if REPLACE_EXISTING_COLLECTION and coll_name in db.list_collection_names():
        print(f"Dropping existing collection '{coll_name}' before import...")
        db[coll_name].drop()

    result = db[coll_name].insert_many(docs)

    print(f"Inserted {len(result.inserted_ids)} documents")

    return True, len(docs)


def send_slack_notification(success_count: int, total_offers: int, date_str: str, error_msg: str = None):
    """Send formatted Slack notification matching the image structure."""
    if not SLACK_NOTIFICATION:
        print("ℹ️ Slack notifications disabled")
        return
    
    if not SLACK_BOT_TOKEN or not SLACK_CHANNEL:
        print("⚠️ Slack credentials missing")
        return

    if error_msg:
        # FAILED message
        message = (
            "🚨 *Flipkart Offers Import Failed*\n"
            f"• Date: {date_str}\n"
            f"• Details: {error_msg}"
        )
    else:
        # SUCCESS message (matching your image)
        message = (
            "✅ *Flipkart Offers Import Completed*\n"
            f"• Date: {date_str}\n"
            f"• Details: {total_offers} offers imported and indexed successfully."
        )

    payload = {
        "channel": SLACK_CHANNEL, 
        "text": message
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
            print("✅ Slack notification sent")
    except Exception as e:
        print(f"Slack Error: {e}")


def run_import_for_date(db, base_path, date_obj):
    """Run import for a single date and return results."""
    date_str = date_obj.strftime("%Y-%m-%d")
    
    try:
        success, count = import_date(db, base_path, date_obj)
        return date_str, success, count, None
    except Exception as e:
        return date_str, False, 0, str(e)


def main():
    if not MONGO_URI or not DB_NAME:
        sys.exit("ERROR: MONGO_URI and/or RATE_CARD_DATABASE_NAME not set.")

    args = sys.argv[1:]

    if len(args) == 0:
        dates = [default_date()]
    elif len(args) == 1:
        dates = [parse_date_arg(args[0])]
    elif len(args) == 2:
        start_date = parse_date_arg(args[0])
        end_date = parse_date_arg(args[1])
        if start_date > end_date:
            sys.exit("ERROR: Start date must be before or equal to end date.")
        dates = list(date_range(start_date, end_date))
    else:
        sys.exit("USAGE: python import_flipkart_offers.py [start_date] [end_date]")

    try:
        base_path = get_base_path()
    except Exception as exc:
        sys.exit(f"ERROR: {exc}")

    print(f"Base path: {base_path}")

    client = MongoClient(MONGO_URI)
    db = client[DB_NAME]

    total_success = 0
    total_offers = 0
    total_failed = 0
    last_date = None

    for date_obj in dates:
        date_str, success, count, error = run_import_for_date(db, base_path, date_obj)
        last_date = date_str
        
        if success:
            total_success += 1
            total_offers += count
        else:
            total_failed += 1
            print(f"ERROR for {date_str}: {error}")
            # Send failure notification immediately
            send_slack_notification(0, 0, date_str, error)

    client.close()

    # Send summary notification only if we had successes
    if total_success > 0:
        send_slack_notification(total_success, total_offers, last_date, None)

    print(f"\nSummary: {total_success} successful, {total_failed} failed, {total_offers} total offers")

    if total_failed > 0:
        sys.exit(1)

if __name__ == "__main__":
    main()