import schedule
import time
import requests
import logging
from datetime import datetime
import sys
import signal

# --- Configuration ---
# Set to True if you strictly want the date to ALWAYS be "27-10-2026"
# Set to False (recommended) to use today's actual date dynamically every day.
HARDCODE_DATE = False
HARDCODED_DATE_STR = "27-10-2026"

BASE_URL = "http://15.235.85.18:9003"

# --- Logging Setup ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[
        logging.FileHandler("scheduler.log"),  # Saves logs to scheduler.log
        logging.StreamHandler(sys.stdout)      # Also prints to console
    ]
)

def get_date_string():
    """Returns the date string based on configuration."""
    if HARDCODE_DATE:
        return HARDCODED_DATE_STR
    return datetime.now().strftime("%d-%m-%Y")

def call_api(endpoint):
    """Makes a GET request to the specified endpoint."""
    date_str = get_date_string()
    url = f"{BASE_URL}/{endpoint}?date={date_str}"
    
    logging.info(f"Attempting to call: {url}")
    try:
        response = requests.get(url, timeout=30)
        response.raise_for_status()  # Raises an HTTPError for bad responses (4xx, 5xx)
        logging.info(f"SUCCESS | {endpoint} | Status: {response.status_code} | Response: {response.text[:150]}")
    except requests.exceptions.Timeout:
        logging.error(f"TIMEOUT | {endpoint} | The request took too long.")
    except requests.exceptions.HTTPError as e:
        logging.error(f"HTTP ERROR | {endpoint} | Status: {response.status_code} | Details: {e}")
    except requests.exceptions.RequestException as e:
        logging.error(f"CONNECTION ERROR | {endpoint} | Details: {e}")

def job_process_ksdb():
    logging.info("--- Running Scheduled Job: process-ksdb ---")
    call_api("process-ksdb")

def job_process_offers():
    logging.info("--- Running Scheduled Job: process-offers ---")
    call_api("process-offers")

# --- Schedule Configuration ---
# 12:30 AM is "00:30" in 24-hour format
schedule.every().day.at("00:30").do(job_process_ksdb)

# 3:00 AM is "03:00" in 24-hour format
schedule.every().day.at("03:00").do(job_process_offers)

# --- Graceful Shutdown Handler ---
def signal_handler(sig, frame):
    logging.info("Shutdown signal received. Stopping scheduler gracefully...")
    sys.exit(0)

signal.signal(signal.SIGINT, signal_handler)   # Handles Ctrl+C
signal.signal(signal.SIGTERM, signal_handler)  # Handles termination signals

# --- Main Loop ---
if __name__ == "__main__":
    logging.info("✅ Scheduler started successfully. Waiting for scheduled times...")
    logging.info(f"Next KSDB run: {schedule.next_run()}")
    
    try:
        while True:
            schedule.run_pending()
            time.sleep(30)  # Check every 30 seconds (low CPU usage)
    except Exception as e:
        logging.error(f"Unexpected error in main loop: {e}")