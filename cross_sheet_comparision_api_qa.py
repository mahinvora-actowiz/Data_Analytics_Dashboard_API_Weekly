"""
cross_sheet_comparison_api.py
--------------------------------
FastAPI endpoint for cross-sheet consistency check.
Compares (keyword, l1_category, l2_category) combinations across
Commission, Fixed Fee, and Reverse Shipping Fee sheets for a single date.
"""

import logging
import os
import tempfile
import uuid
from datetime import datetime
from pathlib import Path
import re 

import duckdb
import pandas as pd
from fastapi import APIRouter, HTTPException, Query
from fastapi.responses import FileResponse
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter
from starlette.background import BackgroundTask
from dotenv import load_dotenv

load_dotenv() 

# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------
BASE_DUCKDB_PATH = Path(os.getenv("RATE_CARD_DUCKDB_PATH", "."))

OUTPUT_DIR = Path(tempfile.gettempdir()) / "qa_reports" / "cross_sheet_comparison"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

SHEET_NAMES = ["Commission", "Fixed Fee", "Reverse Shipping Fee"]
DUCKDB_PREFIXES = {
    "Commission": "commission",
    "Fixed Fee": "fixed_fee",
    "Reverse Shipping Fee": "reverse_shipping_fee",
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("cross_sheet_comparison")

crossSheetComparisonRouter = APIRouter(tags=["cross-sheet-comparison"])


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def validate_date_str(label, value):
    if not DATE_RE.match(value or ""):
        raise HTTPException(status_code=400, detail=f"{label} must be in YYYY-MM-DD format, got '{value}'.")
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        raise HTTPException(status_code=400, detail=f"{label} '{value}' is not a real calendar date.")
    return value


def get_duckdb_path(date_str: str, prefix: str) -> Path:
    """Get DuckDB file path for a given date and sheet prefix."""
    date_fmt = date_str.replace("-", "")
    return BASE_DUCKDB_PATH / f"{prefix}_{date_fmt}.duckdb"


# ---------------------------------------------------------------------------
# Core comparison logic
# ---------------------------------------------------------------------------
def build_cross_sheet_comparison(date_str: str) -> pd.DataFrame:
    """
    Compare (keyword, l1_category, l2_category) combinations across
    all three sheets for the given date.
    """
    key_sets = {}
    all_keys = set()
    errors = []

    for sheet_name, prefix in DUCKDB_PREFIXES.items():
        db_path = get_duckdb_path(date_str, prefix)
        
        if not db_path.exists():
            errors.append(f"{sheet_name} DuckDB file not found: {db_path.name}")
            key_sets[sheet_name] = set()
            continue

        con = duckdb.connect(str(db_path))
        try:
            # Get distinct combinations of keyword, l1_category, l2_category
            # Note: Commission doesn't have seller tier, so we just use these 3 columns
            result = con.execute("""
                SELECT DISTINCT 
                    COALESCE(keyword, '') as keyword,
                    COALESCE(l1_category, '') as l1_category,
                    COALESCE(l2_category, '') as l2_category
                FROM data
                WHERE (keyword IS NOT NULL OR l1_category IS NOT NULL OR l2_category IS NOT NULL)
            """).fetchdf()
            
            key_set = set(zip(result["keyword"], result["l1_category"], result["l2_category"]))
            key_sets[sheet_name] = key_set
            all_keys.update(key_set)
            logger.info(f"{sheet_name}: {len(key_set)} unique (keyword, l1, l2) combinations")
        except Exception as e:
            errors.append(f"Error reading {sheet_name}: {str(e)}")
            key_sets[sheet_name] = set()
        finally:
            con.close()

    if errors:
        logger.warning(f"Warnings during comparison: {errors}")

    # Build comparison DataFrame
    rows = []
    for kw, l1, l2 in all_keys:
        presence = {sheet: (kw, l1, l2) in key_sets[sheet] for sheet in SHEET_NAMES}
        
        # Determine status
        present_in = [s for s in SHEET_NAMES if presence[s]]
        missing_from = [s for s in SHEET_NAMES if not presence[s]]
        
        if len(present_in) == 3:
            status = "Consistent (All 3 sheets)"
        elif len(present_in) == 2:
            status = f"Missing from {', '.join(missing_from)}"
        elif len(present_in) == 1:
            status = f"Only in {present_in[0]}"
        else:
            status = "Not found in any sheet"  # Shouldn't happen
        
        rows.append({
            "Keyword": kw if kw else "N/A",
            "L1 Category": l1 if l1 else "N/A",
            "L2 Category": l2 if l2 else "N/A",
            "In Commission": "Yes" if presence["Commission"] else "No",
            "In Fixed Fee": "Yes" if presence["Fixed Fee"] else "No",
            "In Reverse Shipping Fee": "Yes" if presence["Reverse Shipping Fee"] else "No",
            "Status": status,
        })

    df = pd.DataFrame(rows)
    
    # Sort by status (inconsistent first), then by keyword/category
    status_order = {
        "Only in Commission": 1,
        "Only in Fixed Fee": 2,
        "Only in Reverse Shipping Fee": 3,
        "Missing from Fixed Fee, Reverse Shipping Fee": 4,
        "Missing from Commission, Reverse Shipping Fee": 5,
        "Missing from Commission, Fixed Fee": 6,
        "Missing from Reverse Shipping Fee": 7,
        "Missing from Fixed Fee": 8,
        "Missing from Commission": 9,
        "Missing from Commission, Fixed Fee, Reverse Shipping Fee": 10,
        "Consistent (All 3 sheets)": 11,
    }
    
    df["status_sort"] = df["Status"].map(lambda x: status_order.get(x, 99))
    df = df.sort_values(["status_sort", "Keyword", "L1 Category", "L2 Category"]).drop(columns=["status_sort"])
    
    return df, key_sets


def build_summary_stats(key_sets: dict) -> dict:
    """Build summary statistics."""
    all_keys = set().union(*key_sets.values())
    
    stats = {
        "total_unique_combinations": len(all_keys),
        "commission_only": 0,
        "fixed_fee_only": 0,
        "reverse_shipping_only": 0,
        "commission_and_fixed_fee_only": 0,
        "commission_and_reverse_only": 0,
        "fixed_fee_and_reverse_only": 0,
        "all_three": 0,
    }
    
    for key in all_keys:
        in_commission = key in key_sets.get("Commission", set())
        in_fixed_fee = key in key_sets.get("Fixed Fee", set())
        in_reverse = key in key_sets.get("Reverse Shipping Fee", set())
        
        count = sum([in_commission, in_fixed_fee, in_reverse])
        
        if count == 1:
            if in_commission:
                stats["commission_only"] += 1
            elif in_fixed_fee:
                stats["fixed_fee_only"] += 1
            else:
                stats["reverse_shipping_only"] += 1
        elif count == 2:
            if in_commission and in_fixed_fee:
                stats["commission_and_fixed_fee_only"] += 1
            elif in_commission and in_reverse:
                stats["commission_and_reverse_only"] += 1
            else:
                stats["fixed_fee_and_reverse_only"] += 1
        elif count == 3:
            stats["all_three"] += 1
    
    return stats


# ---------------------------------------------------------------------------
# Excel styling / output
# ---------------------------------------------------------------------------
def style_workbook(df: pd.DataFrame, stats: dict, output_path: Path):
    """Style and save the Excel workbook."""
    GREEN = "C6EFCE"
    YELLOW = "FFEB9C"
    ORANGE = "FFCC99"
    RED = "FFC7CE"
    HEADER_FILL = "305496"
    thin = Side(style="thin", color="BFBFBF")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)
    header_font = Font(bold=True, color="FFFFFF")
    header_align = Alignment(horizontal="center", vertical="center", wrap_text=True)

    def autosize(ws):
        for col_idx, col_name in enumerate(df.columns, start=1):
            max_len = max(
                len(str(col_name)),
                df[col_name].astype(str).map(len).max() if len(df) > 0 else 0
            )
            ws.column_dimensions[get_column_letter(col_idx)].width = min(max_len + 3, 50)

    def style_header(ws):
        for col_idx in range(1, len(df.columns) + 1):
            cell = ws.cell(row=1, column=col_idx)
            cell.font = header_font
            cell.alignment = header_align
            cell.fill = PatternFill(start_color=HEADER_FILL, end_color=HEADER_FILL, fill_type="solid")
            cell.border = border
        ws.row_dimensions[1].height = 28

    # Filter to only show inconsistencies (not "Consistent (All 3 sheets)")
    inconsistencies_df = df[df["Status"] != "Consistent (All 3 sheets)"].copy()
    
    with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
        # 🚀 Sheet 1: Summary Statistics (MOVED TO FIRST)
        summary_df = pd.DataFrame([
            {"Metric": "Total Unique Combinations", "Value": stats["total_unique_combinations"]},
            {"Metric": "Present in All 3 Sheets", "Value": stats["all_three"]},
            {"Metric": "Only in Commission", "Value": stats["commission_only"]},
            {"Metric": "Only in Fixed Fee", "Value": stats["fixed_fee_only"]},
            {"Metric": "Only in Reverse Shipping Fee", "Value": stats["reverse_shipping_only"]},
            {"Metric": "In Commission & Fixed Fee Only", "Value": stats["commission_and_fixed_fee_only"]},
            {"Metric": "In Commission & Reverse Only", "Value": stats["commission_and_reverse_only"]},
            {"Metric": "In Fixed Fee & Reverse Only", "Value": stats["fixed_fee_and_reverse_only"]},
            {"Metric": "", "Value": ""},  # Spacer
            {"Metric": "Total Inconsistencies", "Value": len(inconsistencies_df)},
            {"Metric": "Consistency Rate", "Value": f"{(stats['all_three'] / stats['total_unique_combinations'] * 100) if stats['total_unique_combinations'] > 0 else 0:.2f}%"},
        ])
        
        summary_df.to_excel(writer, sheet_name="Summary", index=False)
        ws_summary = writer.sheets["Summary"]
        
        # Style summary sheet
        for col_idx in range(1, 3):
            cell = ws_summary.cell(row=1, column=col_idx)
            cell.font = header_font
            cell.alignment = header_align
            cell.fill = PatternFill(start_color=HEADER_FILL, end_color=HEADER_FILL, fill_type="solid")
            cell.border = border
        ws_summary.row_dimensions[1].height = 28
        
        for row_idx in range(2, len(summary_df) + 2):
            for col_idx in range(1, 3):
                ws_summary.cell(row=row_idx, column=col_idx).border = border
        
        ws_summary.column_dimensions["A"].width = 40
        ws_summary.column_dimensions["B"].width = 15

        # 🚀 Sheet 2: Only Inconsistencies (filtered out "Consistent" rows)
        if len(inconsistencies_df) > 0:
            inconsistencies_df.to_excel(writer, sheet_name="Inconsistencies", index=False)
            ws = writer.sheets["Inconsistencies"]
            style_header(ws)
            
            # Color code by status
            status_col_idx = list(inconsistencies_df.columns).index("Status") + 1
            for row_idx in range(2, len(inconsistencies_df) + 2):
                status_val = ws.cell(row=row_idx, column=status_col_idx).value
                if status_val.startswith("Only in"):
                    fill_color = ORANGE
                elif status_val.startswith("Missing from"):
                    fill_color = YELLOW
                else:
                    fill_color = RED
                
                for col_idx in range(1, len(inconsistencies_df.columns) + 1):
                    cell = ws.cell(row=row_idx, column=col_idx)
                    cell.border = border
                    if fill_color:
                        cell.fill = PatternFill(start_color=fill_color, end_color=fill_color, fill_type="solid")
            
            autosize(ws)
            ws.freeze_panes = "A2"
            ws.auto_filter.ref = f"A1:{get_column_letter(len(inconsistencies_df.columns))}{len(inconsistencies_df) + 1}"
        else:
            # If no inconsistencies, create a sheet saying all clear
            ws = writer.book.create_sheet("Inconsistencies")
            ws.merge_cells(start_row=2, start_column=1, end_row=4, end_column=7)
            cell = ws.cell(row=2, column=1)
            cell.value = "✅ All categories are consistent across all 3 sheets!"
            cell.font = Font(bold=True, size=13, color="375623")
            cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
            cell.fill = PatternFill(start_color=GREEN, end_color=GREEN, fill_type="solid")
            for col_idx in range(1, 8):
                ws.column_dimensions[get_column_letter(col_idx)].width = 22
            for row_idx in range(2, 5):
                ws.row_dimensions[row_idx].height = 24

    logger.info(f"Excel report generated: {len(inconsistencies_df)} inconsistencies found")
# ---------------------------------------------------------------------------
# Report generation
# ---------------------------------------------------------------------------
def generate_cross_sheet_report(date_str: str) -> Path:
    """Generate the cross-sheet comparison report."""
    logger.info(f"Starting cross-sheet comparison for date: {date_str}")
    
    df, key_sets = build_cross_sheet_comparison(date_str)
    stats = build_summary_stats(key_sets)
    
    logger.info(f"Found {len(df)} unique combinations across all sheets")
    logger.info(f"Consistent in all 3 sheets: {stats['all_three']}")
    
    output_filename = f"cross_sheet_comparison_{date_str}_{uuid.uuid4().hex[:8]}.xlsx"
    output_path = OUTPUT_DIR / output_filename
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    
    style_workbook(df, stats, output_path)
    return output_path


def cleanup_file(path: Path):
    """Delete temporary file after download."""
    try:
        if path.exists():
            path.unlink()
    except Exception as e:
        logger.warning(f"Could not delete temp file {path}: {e}")


# ---------------------------------------------------------------------------
# API Endpoint
# ---------------------------------------------------------------------------
@crossSheetComparisonRouter.get("/cross-sheet-comparison/qa-report")
def get_cross_sheet_comparison_report(
    today_date: str = Query(..., description="Date to compare across sheets, format YYYY-MM-DD"),
):
    """
    Generate a cross-sheet comparison report for (keyword, l1_category, l2_category)
    combinations across Commission, Fixed Fee, and Reverse Shipping Fee sheets.
    """
    date = validate_date_str("date", today_date)
    
    output_path = generate_cross_sheet_report(date)
    
    download_name = f"cross_sheet_comparison_{date}.xlsx"
    return FileResponse(
        path=str(output_path),
        filename=download_name,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        background=BackgroundTask(cleanup_file, output_path),
    )