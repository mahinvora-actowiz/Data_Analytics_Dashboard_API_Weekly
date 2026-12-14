"""
fixed_fee_api_qa.py
---------------------
FastAPI wrapper around the Fixed Fee QA report.
Updated to read directly from per-day DuckDB files (like the dashboard) 
and with cross-sheet/Commission comparison removed.
"""

import logging
import os
import re
import tempfile
import uuid
from datetime import datetime
from pathlib import Path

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
RAW_FILE_PREFIX = "fixed_fee"

# 🚀 KEPT FOR BACKWARD COMPATIBILITY: Other files may still import this
SHEET_NAME = "Fixed Fee" 

KEY_COLS = ["l1_category", "l2_category", "seller tier", "keyword"]
PRICE_COL = "Order Item Value"
METRIC_COL = "Fee charged"

OUTPUT_DIR = Path(tempfile.gettempdir()) / "qa_reports" / "fixed_fee"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

DATE_RE = re.compile(r"^\d{4}-\d{2}-\d{2}$")

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("fixed_fee_qa")

fixedFeeQARouter = APIRouter(tags=["fixed-fee-qa-dashboard"])


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def normalize_columns(df):
    df.columns = [str(c).strip() for c in df.columns]
    return df


def strip_strings(df):
    for c in df.columns:
        if df[c].dtype == object:
            df[c] = df[c].apply(lambda x: x.strip() if isinstance(x, str) else x)
    return df


def load_sheet(path, sheet_name):
    df = pd.read_excel(path, sheet_name=sheet_name)
    df = normalize_columns(df)
    df = strip_strings(df)
    return df


def split_category(df, col="category_name"):
    """
    Split a 'L1 | L2' style category_name into separate l1_category / l2_category
    columns. This is what uniqueness/comparisons key off of now - NOT "keyword".
    """
    df = df.copy()
    if col not in df.columns:
        df["l1_category"] = None
        df["l2_category"] = None
        return df

    parts = df[col].astype(str).str.split("|", n=1, expand=True)
    df["l1_category"] = parts[0].str.strip()
    if parts.shape[1] > 1:
        df["l2_category"] = parts[1].str.strip()
    else:
        df["l2_category"] = None
    return df


def clean_money(val):
    """'₹1,234' -> 1234.0"""
    if pd.isna(val):
        return None
    if isinstance(val, (int, float)):
        return float(val)
    s = str(val).replace("₹", "").replace(",", "").strip()
    try:
        return float(s)
    except ValueError:
        return None


def parse_range_bounds(s):
    """'₹1001 - ₹2500' -> (1001.0, 2500.0)"""
    if not isinstance(s, str):
        return (None, None)
    nums = [float(x.replace(",", "")) for x in re.findall(r"[\d,]+(?:\.\d+)?", s.replace("₹", ""))]
    return (nums[0], nums[1]) if len(nums) >= 2 else (None, None)


def validate_date_str(label, value):
    if not DATE_RE.match(value or ""):
        raise HTTPException(status_code=400, detail=f"{label} must be in YYYY-MM-DD format, got '{value}'.")
    try:
        datetime.strptime(value, "%Y-%m-%d")
    except ValueError:
        raise HTTPException(status_code=400, detail=f"{label} '{value}' is not a real calendar date.")
    return value



# ---------------------------------------------------------------------------
# Core comparison (atomic-range alignment, reading directly from DuckDB)
# ---------------------------------------------------------------------------
def build_comparison(con) -> pd.DataFrame:
    key_sel = ", ".join([f'"{c}"' for c in KEY_COLS])
    key_sel_a = ", ".join([f'a."{c}"' for c in KEY_COLS])
    key_join_af = " AND ".join([f'a."{c}" = f."{c}"' for c in KEY_COLS])
    key_join_am = " AND ".join([f'a."{c}" = m."{c}"' for c in KEY_COLS])

    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW new_numeric AS
        SELECT {key_sel}, "{PRICE_COL}" AS range_label, _lo AS lo, _hi AS hi
        FROM new_df WHERE _lo IS NOT NULL AND _hi IS NOT NULL
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW old_numeric AS
        SELECT {key_sel}, "{PRICE_COL}" AS range_label, _lo AS lo, _hi AS hi
        FROM old_df WHERE _lo IS NOT NULL AND _hi IS NOT NULL
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW new_nonnumeric AS
        SELECT DISTINCT {key_sel}, "{PRICE_COL}" AS range_label
        FROM new_df WHERE _lo IS NULL OR _hi IS NULL
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW old_nonnumeric AS
        SELECT DISTINCT {key_sel}, "{PRICE_COL}" AS range_label
        FROM old_df WHERE _lo IS NULL OR _hi IS NULL
    """)

    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW lo_points AS
        SELECT {key_sel}, lo, 'Today' AS source FROM new_numeric
        UNION ALL
        SELECT {key_sel}, lo, 'Yesterday' AS source FROM old_numeric
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW lo_agg AS
        SELECT {key_sel}, lo,
               COUNT(DISTINCT source) AS n_sources,
               MAX(source) AS one_source
        FROM lo_points
        GROUP BY {key_sel}, lo
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW group_max_hi AS
        SELECT {key_sel}, MAX(hi) AS max_hi
        FROM (
            SELECT {key_sel}, hi FROM new_numeric
            UNION ALL
            SELECT {key_sel}, hi FROM old_numeric
        )
        GROUP BY {key_sel}
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW atomic_edges AS
        SELECT
            {key_sel_a},
            a.lo,
            LEAD(a.lo) OVER (PARTITION BY {key_sel_a} ORDER BY a.lo) AS next_lo,
            CASE WHEN a.n_sources = 2 THEN 'Both'
                 WHEN a.one_source = 'Today' THEN 'Today only'
                 ELSE 'Yesterday only' END AS Range_Source,
            m.max_hi
        FROM lo_agg a
        JOIN group_max_hi m ON {key_join_am}
    """)
    con.execute("""
        CREATE OR REPLACE TEMP VIEW atomic_ranges AS
        SELECT *,
            lo AS _lo,
            CASE WHEN next_lo IS NOT NULL THEN next_lo - 1 ELSE max_hi END AS _hi,
            ROW_NUMBER() OVER () AS _row_id
        FROM atomic_edges
    """)

    def fee_lookup_numeric(df_alias, suffix):
        return f"""
        {suffix}_contained AS (
            SELECT * FROM (
                SELECT a._row_id AS rid, f."{METRIC_COL}" AS fee,
                    ROW_NUMBER() OVER (
                        PARTITION BY a._row_id ORDER BY (f._hi - f._lo)
                    ) AS rn
                FROM atomic_ranges a
                JOIN {df_alias} f ON {key_join_af}
                WHERE f._lo IS NOT NULL AND f._hi IS NOT NULL
                  AND a._lo >= f._lo AND a._lo <= f._hi
            ) t WHERE rn = 1
        ),
        {suffix}_nearest AS (
            SELECT a._row_id AS rid, f."{METRIC_COL}" AS fee
            FROM atomic_ranges a
            ASOF LEFT JOIN {df_alias} f
                ON {key_join_af} AND f._lo <= a._lo
        )
        """

    today_num_ctes = fee_lookup_numeric("new_df", "tnum")
    yesterday_num_ctes = fee_lookup_numeric("old_df", "ynum")

    sql_numeric = f"""
    WITH {today_num_ctes},
    {yesterday_num_ctes}
    SELECT
        {key_sel_a},
        '₹' || CAST(a._lo AS BIGINT) || ' - ₹' || CAST(a._hi AS BIGINT) AS OrderItemValue,
        a._lo AS sort_lo,
        COALESCE(tc.fee, tn.fee) AS Fee_Today,
        COALESCE(yc.fee, yn.fee) AS Fee_Yesterday,
        a.Range_Source
    FROM atomic_ranges a
    LEFT JOIN tnum_contained tc ON tc.rid = a._row_id
    LEFT JOIN tnum_nearest   tn ON tn.rid = a._row_id
    LEFT JOIN ynum_contained yc ON yc.rid = a._row_id
    LEFT JOIN ynum_nearest   yn ON yn.rid = a._row_id
    """

    nn_join = " AND ".join([f'n."{c}" = o."{c}"' for c in KEY_COLS]) + \
        " AND n.range_label = o.range_label"
    key_sel_coalesce = ", ".join(
        [f'COALESCE(n."{c}", o."{c}") AS "{c}"' for c in KEY_COLS]
    )
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW nonnum_union_raw AS
        SELECT
            {key_sel_coalesce},
            COALESCE(n.range_label, o.range_label) AS range_label,
            CASE WHEN n.range_label IS NOT NULL AND o.range_label IS NOT NULL THEN 'Both'
                 WHEN n.range_label IS NOT NULL THEN 'Today only'
                 ELSE 'Yesterday only' END AS Range_Source
        FROM new_nonnumeric n
        FULL OUTER JOIN old_nonnumeric o
          ON {nn_join}
    """)
    con.execute("""
        CREATE OR REPLACE TEMP VIEW nonnum_union AS
        SELECT *, ROW_NUMBER() OVER () AS _row_id
        FROM nonnum_union_raw
    """)

    def fee_lookup_exact(df_alias, suffix):
        return f"""
        {suffix}_exact AS (
            SELECT a._row_id AS rid, f."{METRIC_COL}" AS fee
            FROM nonnum_union a
            JOIN {df_alias} f ON {key_join_af} AND f."{PRICE_COL}" = a.range_label
        )
        """

    today_nn_ctes = fee_lookup_exact("new_df", "tnn")
    yesterday_nn_ctes = fee_lookup_exact("old_df", "ynn")

    sql_nonnumeric = f"""
    WITH {today_nn_ctes},
    {yesterday_nn_ctes}
    SELECT
        {key_sel_a},
        a.range_label AS OrderItemValue,
        CAST(NULL AS DOUBLE) AS sort_lo,
        te.fee AS Fee_Today,
        ye.fee AS Fee_Yesterday,
        a.Range_Source
    FROM nonnum_union a
    LEFT JOIN tnn_exact te ON te.rid = a._row_id
    LEFT JOIN ynn_exact ye ON ye.rid = a._row_id
    """

    sql = f"""
    SELECT * FROM ({sql_numeric})
    UNION ALL
    SELECT * FROM ({sql_nonnumeric})
    ORDER BY {", ".join([f'"{c}"' for c in KEY_COLS])}, sort_lo NULLS LAST, OrderItemValue
    """
    merged = con.execute(sql).df()

    merged["OrderItemValue_Today"] = merged["OrderItemValue"]
    merged["OrderItemValue_Yesterday"] = merged["OrderItemValue"]
    merged["Difference"] = merged["Fee_Today"] - merged["Fee_Yesterday"]
    merged["Variance"] = merged["Difference"].apply(lambda x: None if pd.isna(x) else (x != 0))

    rename_map = {
        "OrderItemValue_Today": "Order Item Value_Today (INR)",
        "Fee_Today": "Fee charged_Today (INR)",
        "OrderItemValue_Yesterday": "Order Item Value_Yesterday (INR)",
        "Fee_Yesterday": "Fee charged_Yesterday (INR)",
        "Range_Source": "Range Source",
    }
    merged = merged.rename(columns=rename_map)

    final_cols = [
        "l1_category", "l2_category", "seller tier", "keyword",
        "Order Item Value_Today (INR)", "Fee charged_Today (INR)",
        "Order Item Value_Yesterday (INR)", "Fee charged_Yesterday (INR)",
        "Difference", "Variance", "Range Source",
    ]
    return merged[final_cols]


# ---------------------------------------------------------------------------
# Anomaly extraction
# ---------------------------------------------------------------------------
def build_anomaly_report(merged):
    anomalies = merged[merged["Range Source"] != "Both"].copy()

    empty_cols = [
        "L1 Category", "L2 Category", "seller tier", "keyword",
        "Order Item Value (INR)", "Status", "Fee charged (INR)",
    ]
    if anomalies.empty:
        return pd.DataFrame(columns=empty_cols)

    anomalies["Fee charged (INR)"] = anomalies.apply(
        lambda r: r["Fee charged_Today (INR)"] if r["Range Source"] == "Today only" else r["Fee charged_Yesterday (INR)"],
        axis=1,
    )
    anomalies["Order Item Value (INR)"] = anomalies.apply(
        lambda r: r["Order Item Value_Today (INR)"] if r["Range Source"] == "Today only" else r["Order Item Value_Yesterday (INR)"],
        axis=1,
    )
    anomalies["Status"] = anomalies["Range Source"].map({
        "Today only": "Only in Today (New)",
        "Yesterday only": "Only in Yesterday (Missing)",
    })

    rename_map = {
        "l1_category": "L1 Category",
        "l2_category": "L2 Category",
        "seller tier": "seller tier",
        "keyword": "keyword",
    }
    anomalies = anomalies.rename(columns=rename_map)
    anomalies = anomalies[empty_cols].reset_index(drop=True)
    anomalies = anomalies.sort_values(
        ["Status", "L1 Category", "L2 Category", "seller tier", "keyword"]
    ).reset_index(drop=True)
    return anomalies


def build_changed_values(merged):
    """
    Build changed values report - records where fees actually changed.
    Now includes better debugging and catches edge cases.
    """
    # Debug: Log what we're seeing
    logger.info(f"Total merged records: {len(merged)}")
    logger.info(f"Range Source distribution:\n{merged['Range Source'].value_counts()}")
    logger.info(f"Records with non-null Difference: {merged['Difference'].notna().sum()}")
    logger.info(f"Records with Difference != 0: {(merged['Difference'] != 0).sum()}")
    
    # Check records that have both today and yesterday fees but might not be tagged as "Both"
    has_both_fees = merged[
        merged['Fee charged_Today (INR)'].notna() & 
        merged['Fee charged_Yesterday (INR)'].notna()
    ]
    logger.info(f"Records with both today and yesterday fees: {len(has_both_fees)}")
    
    # Primary filter: "Both" AND fee changed
    both_changed = merged[
        (merged["Range Source"] == "Both") & 
        (merged["Difference"].notna()) & 
        (merged["Difference"] != 0)
    ].copy()
    
    logger.info(f"Records with Range Source='Both' and Difference!=0: {len(both_changed)}")
    
    # ALSO include records that have both fees but weren't tagged as "Both"
    # This catches potential matching issues in the atomic range logic
    has_both_fees_changed = merged[
        (merged["Range Source"] != "Both") &  # Not already included
        (merged['Fee charged_Today (INR)'].notna()) &
        (merged['Fee charged_Yesterday (INR)'].notna()) &
        (merged["Difference"].notna()) &
        (merged["Difference"] != 0)
    ].copy()
    
    logger.info(f"Records with both fees but Range Source!='Both': {len(has_both_fees_changed)}")
    
    # Combine both sets
    if len(has_both_fees_changed) > 0:
        logger.warning(f"Including {len(has_both_fees_changed)} records that have both fees but weren't tagged as 'Both'")
        both = pd.concat([both_changed, has_both_fees_changed], ignore_index=True)
    else:
        both = both_changed
    
    empty_cols = [
        "L1 Category", "L2 Category", "seller tier", "keyword",
        "Order Item Value (INR)",
        "Fee charged_Today (INR)", "Fee charged_Yesterday (INR)", "Difference",
    ]
    
    if both.empty:
        return pd.DataFrame(columns=empty_cols)

    rename_map = {
        "l1_category": "L1 Category",
        "l2_category": "L2 Category",
        "seller tier": "seller tier",
        "keyword": "keyword",
        "Order Item Value_Today (INR)": "Order Item Value (INR)",
    }
    both = both.rename(columns=rename_map)
    both = both[empty_cols].reset_index(drop=True)
    both = both.sort_values(["L1 Category", "L2 Category", "seller tier", "keyword"]).reset_index(drop=True)
    return both

def build_summary(anomalies, changed_values):
    empty_cols = [
        "L1 Category", "L2 Category", "seller tier", "keyword",
        "New in Today", "Missing vs Yesterday", "Fee Changed", "Total"
    ]
    if anomalies.empty and changed_values.empty:
        return pd.DataFrame(columns=empty_cols)

    # 1. Process Anomalies
    if not anomalies.empty:
        a = anomalies.groupby(["L1 Category", "L2 Category", "seller tier", "keyword", "Status"]).size().unstack(fill_value=0)
        for col in ["Only in Today (New)", "Only in Yesterday (Missing)"]:
            if col not in a.columns:
                a[col] = 0
        a = a.rename(columns={
            "Only in Today (New)": "New in Today",
            "Only in Yesterday (Missing)": "Missing vs Yesterday",
        })
    else:
        a = pd.DataFrame()

    # 2. Process Changed Values
    if not changed_values.empty:
        c = changed_values.groupby(["L1 Category", "L2 Category", "seller tier", "keyword"]).size().rename("Fee Changed")
    else:
        c = pd.Series(dtype=int)

    # 3. Combine
    if not a.empty and not c.empty:
        grp = a.join(c, how="outer").fillna(0)
    elif not a.empty:
        grp = a.copy()
        grp["Fee Changed"] = 0
    else:
        grp = pd.DataFrame(c).fillna(0)
        grp["New in Today"] = 0
        grp["Missing vs Yesterday"] = 0

    for col in ["New in Today", "Missing vs Yesterday", "Fee Changed"]:
        if col not in grp.columns:
            grp[col] = 0
        grp[col] = grp[col].astype(int)
        
    grp["Total"] = grp["New in Today"] + grp["Missing vs Yesterday"] + grp["Fee Changed"]
    
    grp = grp.reset_index()
    
    grp = grp[["L1 Category", "L2 Category", "seller tier", "keyword", "New in Today", "Missing vs Yesterday", "Fee Changed", "Total"]]
    grp = grp.sort_values("Total", ascending=False).reset_index(drop=True)

    total_row = pd.DataFrame([{
        "L1 Category": "TOTAL",
        "L2 Category": "",
        "seller tier": "",
        "keyword": "",
        "New in Today": int(grp["New in Today"].sum()),
        "Missing vs Yesterday": int(grp["Missing vs Yesterday"].sum()),
        "Fee Changed": int(grp["Fee Changed"].sum()),
        "Total": int(grp["Total"].sum()),
    }])
    
    return pd.concat([grp, total_row], ignore_index=True)


# ---------------------------------------------------------------------------
# Excel styling / output
# ---------------------------------------------------------------------------
def style_workbook(anomalies, summary, changed_values, output_path):
    GREEN = "C6EFCE"
    RED = "FFC7CE"
    YELLOW = "FFF2CC"
    ALL_CLEAR_FILL = "E2EFDA"
    HEADER_FILL = "305496"
    thin = Side(style="thin", color="BFBFBF")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)
    header_font = Font(bold=True, color="FFFFFF")
    header_align = Alignment(horizontal="center", vertical="center", wrap_text=True)

    def autosize(ws, df):
        for col_idx, col_name in enumerate(df.columns, start=1):
            sample = df[col_name].astype(str).tolist()[:300]

            def safe_len(v):
                try:
                    if pd.isna(v):
                        return 0
                except Exception:
                    pass
                return len(str(v))

            max_len = max([len(str(col_name))] + [safe_len(s) for s in sample])
            ws.column_dimensions[get_column_letter(col_idx)].width = min(max_len + 3, 40)

    def style_header(ws, ncols):
        for col_idx in range(1, ncols + 1):
            cell = ws.cell(row=1, column=col_idx)
            cell.font = header_font
            cell.alignment = header_align
            cell.fill = PatternFill(start_color=HEADER_FILL, end_color=HEADER_FILL, fill_type="solid")
            cell.border = border
        ws.row_dimensions[1].height = 28

    def write_all_clear(writer, sheet_name, message, ncols=6):
        ws = writer.book.create_sheet(sheet_name)
        ws.merge_cells(start_row=2, start_column=1, end_row=4, end_column=max(ncols, 4))
        cell = ws.cell(row=2, column=1)
        cell.value = f"✅  {message}"
        cell.font = Font(bold=True, size=13, color="375623")
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        cell.fill = PatternFill(start_color=ALL_CLEAR_FILL, end_color=ALL_CLEAR_FILL, fill_type="solid")
        for col_idx in range(1, max(ncols, 4) + 1):
            ws.column_dimensions[get_column_letter(col_idx)].width = 22
        for row_idx in range(2, 5):
            ws.row_dimensions[row_idx].height = 24
        return ws

    with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
        if anomalies.empty:
            write_all_clear(
                writer, "Anomalies",
                "No anomalies found — every bracket in Today's file matches Yesterday's file (nothing added or missing).",
                ncols=7,
            )
        else:
            anomalies.to_excel(writer, sheet_name="Anomalies", index=False)
            ws = writer.sheets["Anomalies"]
            style_header(ws, len(anomalies.columns))
            status_col_idx = list(anomalies.columns).index("Status") + 1
            max_row, max_col = ws.max_row, ws.max_column
            for row_idx in range(2, max_row + 1):
                status_val = ws.cell(row=row_idx, column=status_col_idx).value
                fill_color = GREEN if status_val == "Only in Today (New)" else RED if status_val else None
                for col_idx in range(1, max_col + 1):
                    cell = ws.cell(row=row_idx, column=col_idx)
                    cell.border = border
                    if fill_color:
                        cell.fill = PatternFill(start_color=fill_color, end_color=fill_color, fill_type="solid")
            autosize(ws, anomalies)
            ws.freeze_panes = "A2"
            ws.auto_filter.ref = f"A1:{get_column_letter(max_col)}{max_row}"

        if summary.empty:
            write_all_clear(
                writer, "Summary",
                "No differences found between Today and Yesterday — nothing to summarize.",
                ncols=8,
            )
        else:
            summary.to_excel(writer, sheet_name="Summary", index=False)
            ws2 = writer.sheets["Summary"]
            style_header(ws2, len(summary.columns))
            max_row2, max_col2 = ws2.max_row, ws2.max_column
            for row_idx in range(2, max_row2 + 1):
                is_total = ws2.cell(row=row_idx, column=1).value == "TOTAL"
                for col_idx in range(1, max_col2 + 1):
                    cell = ws2.cell(row=row_idx, column=col_idx)
                    cell.border = border
                    cell.alignment = Alignment(horizontal="center" if col_idx > 1 else "left")
                    if is_total:
                        cell.font = Font(bold=True)
                        cell.fill = PatternFill(start_color="D9D9D9", end_color="D9D9D9", fill_type="solid")
            autosize(ws2, summary)
            ws2.freeze_panes = "A2"

        if changed_values.empty:
            write_all_clear(
                writer, "Changed Values",
                "No fee value changes found — every matching bracket has an identical Fee charged in both files.",
                ncols=8,
            )
        else:
            changed_values.to_excel(writer, sheet_name="Changed Values", index=False)
            ws3 = writer.sheets["Changed Values"]
            style_header(ws3, len(changed_values.columns))
            diff_col_idx = None
            if "Difference" in changed_values.columns:
                diff_col_idx = list(changed_values.columns).index("Difference") + 1
            max_row3, max_col3 = ws3.max_row, ws3.max_column
            for row_idx in range(2, max_row3 + 1):
                for col_idx in range(1, max_col3 + 1):
                    ws3.cell(row=row_idx, column=col_idx).border = border
                if diff_col_idx:
                    val = ws3.cell(row=row_idx, column=diff_col_idx).value
                    if val not in (None, "") and not pd.isna(val) and val != 0:
                        for col_idx in range(1, max_col3 + 1):
                            ws3.cell(row=row_idx, column=col_idx).fill = PatternFill(
                                start_color=YELLOW, end_color=YELLOW, fill_type="solid"
                            )
                        ws3.cell(row=row_idx, column=diff_col_idx).font = Font(bold=True)
            autosize(ws3, changed_values)
            ws3.freeze_panes = "A2"
            ws3.auto_filter.ref = f"A1:{get_column_letter(max_col3)}{max_row3}"

        writer.book.move_sheet("Summary", offset=-1)


# ---------------------------------------------------------------------------
# Report generation (date-parameterized - reads directly from DuckDB)
# ---------------------------------------------------------------------------
def generate_qa_report(today_str: str, yesterday_str: str) -> Path:
    if not BASE_DUCKDB_PATH.exists():
        raise HTTPException(status_code=500, detail="RATE_CARD_DUCKDB_PATH directory does not exist on the server.")

    today_fmt = today_str.replace("-", "")
    yesterday_fmt = yesterday_str.replace("-", "")

    today_file = BASE_DUCKDB_PATH / f"{RAW_FILE_PREFIX}_{today_fmt}.duckdb"
    yesterday_file = BASE_DUCKDB_PATH / f"{RAW_FILE_PREFIX}_{yesterday_fmt}.duckdb"

    missing_msgs = []
    if not today_file.exists():
        missing_msgs.append(f"Today's rate card DuckDB file not found for date '{today_str}'")
    if not yesterday_file.exists():
        missing_msgs.append(f"Yesterday's rate card DuckDB file not found for date '{yesterday_str}'")
    
    if missing_msgs:
        raise HTTPException(status_code=404, detail=" | ".join(missing_msgs))

    con = duckdb.connect()
    try:
        con.execute(f"ATTACH '{today_file.as_posix()}' AS today_db (READ_ONLY)")
        con.execute(f"ATTACH '{yesterday_file.as_posix()}' AS yesterday_db (READ_ONLY)")
        con.execute("CREATE OR REPLACE TEMP VIEW new_df AS SELECT * FROM today_db.data")
        con.execute("CREATE OR REPLACE TEMP VIEW old_df AS SELECT * FROM yesterday_db.data")
        
        merged = build_comparison(con)
    except duckdb.Error as e:
        raise HTTPException(status_code=500, detail=f"DuckDB comparison failed: {e}")
    finally:
        con.close()

    anomalies = build_anomaly_report(merged)
    changed_values = build_changed_values(merged)
    summary = build_summary(anomalies, changed_values)

    logger.info(
        "Fixed Fee QA: today=%s yesterday=%s anomalies=%d changed=%d",
        today_str, yesterday_str, len(anomalies), len(changed_values),
    )

    output_filename = f"fixed_fee_ANOMALIES_{today_str}_{yesterday_str}_{uuid.uuid4().hex[:8]}.xlsx"
    output_path = OUTPUT_DIR / output_filename
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    
    style_workbook(anomalies, summary, changed_values, str(output_path))
    return output_path


def cleanup_file(path: Path):
    try:
        if path.exists():
            path.unlink()
    except Exception as e:
        logger.warning("Could not delete temp file %s: %s", path, e)


# ---------------------------------------------------------------------------
# API
# ---------------------------------------------------------------------------
@fixedFeeQARouter.get("/fixed-fee/qa-report")
def get_fixed_fee_qa_report(
    today_date: str = Query(..., description="Today's rate card date, format YYYY-MM-DD"),
    yesterday_date: str = Query(..., description="Yesterday's rate card date, format YYYY-MM-DD"),
):
    today_date = validate_date_str("today_date", today_date)
    yesterday_date = validate_date_str("yesterday_date", yesterday_date)

    output_path = generate_qa_report(today_date, yesterday_date)

    download_name = f"fixed_fee_ANOMALIES_{today_date}_{yesterday_date}.xlsx"
    return FileResponse(
        path=str(output_path),
        filename=download_name,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        background=BackgroundTask(cleanup_file, output_path),
    )