
"""Shared configuration for the analytics pipeline - OPTIMIZED."""
import os
from dotenv import load_dotenv

# Load env variables (safe to call multiple times, only loads once)
load_dotenv()

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
PARQUET_DIR = os.getenv("PARQUET_DIR")
DUCKDB_DIR = os.getenv("DUCKDB_DIR")
DUCKDB_FILE=os.getenv("DUCKDB_FILE")
PORT=int(os.getenv("PORT"))

DB_PATH = os.path.join(DUCKDB_DIR, DUCKDB_FILE)

os.makedirs(PARQUET_DIR, exist_ok=True)

# Category hierarchy
LEVELS = ["l1", "l2", "l3", "l4"]

# Price ranges for filtering (user input)
ALLOWED_PRICE_RANGES = [
    "1=1", "0-100", "100-200", "200-300", "300-400", "400-500",
    "500-600", "600-700", "700-800", "800-900", "900-1000", "1000+"
]

# Distribution buckets (for histograms)
PRICE_DIST_RANGES = [
    "0-100", "100-200", "200-300", "300-400", "400-500", "500-600",
    "600-700", "700-800", "800-900", "900-1000", "1000+"
]

RATINGS_DIST_RANGES = PRICE_DIST_RANGES.copy()

# Diff buckets (for change histograms) - 50-unit increments
PRICE_DIFF_RANGES = [
    "0-50", "50-100", "100-150", "150-200", "200-250", "250-300",
    "300-350", "350-400", "400-450", "450-500", "500-550", "550-600",
    "600-650", "650-700", "700-750", "750-800", "800-850", "850-900",
    "900-950", "950-1000", "1000+"
]

RATINGS_DIFF_RANGES = PRICE_DIFF_RANGES.copy()

RATING_CHANGE_THRESHOLD = 1000

DUCKDB_THREADS = 2
DUCKDB_MEMORY_LIMIT = "1GB"  # Reduced from 4GB - plenty for indexed reads

DB_SEMAPHORE_SIZE = 8

# Pre-computed bucket-to-range mappings (avoids repeated list lookups)
PRICE_BUCKET_TO_RANGE = {i: r for i, r in enumerate(PRICE_DIST_RANGES)}
PRICE_BUCKET_TO_RANGE[None] = PRICE_DIST_RANGES[-1]
PRICE_BUCKET_TO_RANGE[10] = PRICE_DIST_RANGES[-1]  # Cap at 1000+
for i in range(11, 100):
    PRICE_BUCKET_TO_RANGE[i] = PRICE_DIST_RANGES[-1]

RATINGS_BUCKET_TO_RANGE = PRICE_BUCKET_TO_RANGE.copy()

PRICE_DIFF_BUCKET_TO_RANGE = {i: r for i, r in enumerate(PRICE_DIFF_RANGES)}
PRICE_DIFF_BUCKET_TO_RANGE[None] = PRICE_DIFF_RANGES[-1]
PRICE_DIFF_BUCKET_TO_RANGE[20] = PRICE_DIFF_RANGES[-1]
for i in range(21, 100):
    PRICE_DIFF_BUCKET_TO_RANGE[i] = PRICE_DIFF_RANGES[-1]

RATINGS_DIFF_BUCKET_TO_RANGE = PRICE_DIFF_BUCKET_TO_RANGE.copy()

DISCOUNT_MRP_DIST_RANGES = [f"{i}-{i+100}" for i in range(0, 1000, 100)] + ["1000+"]
DISCOUNT_MRP_BUCKET_TO_RANGE = {i: f"{i*100}-{(i+1)*100}" for i in range(10)}
DISCOUNT_MRP_BUCKET_TO_RANGE[None] = "1000+"