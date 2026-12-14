"""
compare_fixed_fee.py
---------------------
Builds a merged comparison sheet for the "Fixed Fee" tab, with the exact
field layout from the example:

    L1 Category | L2 Category | seller tier
    | Order Item Value_Today (INR) | Fee charged_Today (INR)
    | Order Item Value_Yesterday (INR) | Fee charged_Yesterday (INR)
    | Difference | Variance | Range Source

Matching logic
---------------
Aug (Today) and July (Yesterday) can split "Order Item Value" into
completely different sets of ranges - either file can have more, fewer,
or differently-bounded brackets than the other, and this can vary by
group. Ranges are no longer merged by matching label text (which used to
let two ranges like "501 - 1500" (Today) and "501 - 1000" / "1001 -
10000000" (Yesterday) collide on the same lower bound with different
upper bounds). Instead, for every (keyword, category_name, seller tier)
group, the ranges are rebuilt from scratch as an ALIGNED PARTITION:

  1. Collect every distinct lower bound that appears in EITHER file's
     ranges for that group.
  2. Sort those lower bounds. Each consecutive pair of lower bounds
     defines one brand-new "atomic" range: [lo_i, lo_(i+1) - 1]. The very
     last atomic range runs from its lo up to the largest upper bound
     seen anywhere in the group (across both files).
  3. This guarantees the output has exactly ONE row per lower bound per
     group - no lower bound ever appears twice with different upper
     bounds, and the atomic ranges tile the group with no gaps/overlaps.
  4. Each atomic range is tagged Range Source = "Both" if that lower
     bound existed natively in both files' own rate cards, or
     "Today only" / "Yesterday only" if it was only a boundary in one of
     them (and had to be introduced into the other file's coverage by
     splitting).

For every atomic range (range R, lower bound L), the fee under EACH file
is looked up independently against that file's own rate card:
  a. Point-in-range - find that file's bracket whose [low, high]
     contains L (tightest one if several qualify). Because every atomic
     range's boundaries come from breakpoints of BOTH files, an atomic
     range can never straddle a bracket boundary in either file, so this
     always lands inside a single bracket when that file has coverage.
  b. Else nearest-lower fallback - that file's bracket with the largest
     low <= L (covers L being above that file's last bracket).
  c. Else leave blank (group/range has no coverage at all in that file).

Rows whose "Order Item Value" isn't a parseable numeric range (e.g. a
flat/free-text label) are handled separately with the old label-based
union + exact match, since there's nothing to split.

Rows are sorted by the key columns, then by the range's lower bound.

DuckDB does all of this as set-based SQL (window functions for the
breakpoint partition, FULL OUTER JOIN for the non-numeric union,
window-function joins for the fee lookups) - no per-row Python loops,
which matters once these sheets have tens of thousands of rows.

Date handling
-------------
"Today" / "Yesterday" are computed right here, at import time - no
command-line date arguments, no separate date file. Same convention as
compare_reverse_shipping_fee.py:

  - "Today"     = current IST calendar date + 1 day
    "Yesterday" = current IST calendar date
    (rate card files are named one day ahead of the actual run date -
    intentional, kept as-is.)
  - Computed against a fixed UTC+5:30 (IST) offset rather than the
    server's own local clock, since the OVH box is in Canada but the
    business day is India's. IST has no DST, so a fixed offset is safe.

Config (BASE_NETWORK_PATH, OUTPUT_DIR) is read from environment
variables / a .env file next to this script - see .env.example.

Usage
-----
    python compare_fixed_fee.py

Output:
    Prints "OUTPUT_FILE=<absolute path>" (plus TODAY=/YESTERDAY=) at the
    end of stdout so the .bat file can pick up exactly where the file
    went and which dates to pass to the insert script.
"""

import os
import re
import duckdb
import pandas as pd
from openpyxl.styles import PatternFill, Font, Alignment, Border, Side
from openpyxl.utils import get_column_letter
from datetime import datetime, timedelta
from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------

today = datetime.now() - timedelta(days=9) 
yesterday = today - timedelta(days=1)

TODAY_STR = today.strftime("%Y-%m-%d")
YESTERDAY_STR = yesterday.strftime("%Y-%m-%d")

RATE_CARD_BASE_NETWORK_PATH = os.getenv("RATE_CARD_BASE_NETWORK_PATH")
# Where the output xlsx gets written. Defaults to this script's own folder
# so the .bat file always knows where to look without extra config.
OUTPUT_DIR = os.getenv("FIXED_FEE_OUTPUT_DIR", os.path.dirname(os.path.abspath(__file__)))
os.makedirs(OUTPUT_DIR, exist_ok=True)

if not RATE_CARD_BASE_NETWORK_PATH:
    raise SystemExit(
        "RATE_CARD_BASE_NETWORK_PATH is not set. Add it to your .env file (see .env.example)."
    )

OLD_FILE = os.path.join(RATE_CARD_BASE_NETWORK_PATH, f"flipkart_rate_card_{YESTERDAY_STR}.xlsx")
NEW_FILE = os.path.join(RATE_CARD_BASE_NETWORK_PATH, f"flipkart_rate_card_{TODAY_STR}.xlsx")
SHEET_NAME = "Fixed Fee"
# NOTE: filename order kept exactly as original (Yesterday_Today) - this
# is just the intermediate xlsx name, unrelated to the Mongo collection
# name (which insert_fixed_fee.py builds separately as Today_Yesterday).
OUTPUT_FILE = os.path.join(OUTPUT_DIR, f"fixed_fee_{TODAY_STR}_{YESTERDAY_STR}.xlsx")

KEY_COLS = ["keyword", "category_name", "seller tier"]
PRICE_COL = "Order Item Value"
METRIC_COL = "Fee charged"
DATE_COL = "Date"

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
    if not os.path.exists(path):
        raise SystemExit(f"File not found: {path}")
    df = pd.read_excel(path, sheet_name=sheet_name)
    df = normalize_columns(df)
    df = strip_strings(df)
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


def fmt_inr(n):
    """1001.0 -> '₹1001' (int-formatted, no thousands separators, matching source style)"""
    if n is None or pd.isna(n):
        return ""
    n = float(n)
    if n == int(n):
        return f"₹{int(n)}"
    return f"₹{n}"


# ---------------------------------------------------------------------------
# Core comparison
# ---------------------------------------------------------------------------
def build_comparison(con, old_df, new_df):
    old_df = old_df.copy()
    new_df = new_df.copy()

    old_df[METRIC_COL] = old_df[METRIC_COL].apply(clean_money)
    new_df[METRIC_COL] = new_df[METRIC_COL].apply(clean_money)

    for d in (old_df, new_df):
        bounds = d[PRICE_COL].map(parse_range_bounds)
        d["_lo"] = bounds.map(lambda t: t[0])
        d["_hi"] = bounds.map(lambda t: t[1])

    con.register("old_df", old_df)
    con.register("new_df", new_df)

    key_sel = ", ".join([f'"{c}"' for c in KEY_COLS])
    key_sel_a = ", ".join([f'a."{c}"' for c in KEY_COLS])
    key_join_ab = " AND ".join([f'a."{c}" = b."{c}"' for c in KEY_COLS])
    key_join_af = " AND ".join([f'a."{c}" = f."{c}"' for c in KEY_COLS])
    key_join_am = " AND ".join([f'a."{c}" = m."{c}"' for c in KEY_COLS])

    # -----------------------------------------------------------------
    # Split each file's rows into "numeric range" rows (parseable
    # lo/hi, e.g. "₹501 - ₹1000") vs "non-numeric" rows (flat / free
    # text labels with nothing to split).
    # -----------------------------------------------------------------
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

    # -----------------------------------------------------------------
    # 1) NUMERIC ranges: rebuild as an aligned partition of atomic
    #    ranges from the union of both files' lower bounds, per group.
    # -----------------------------------------------------------------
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
                SELECT a._row_id AS rid, f."{METRIC_COL}" AS fee, f."{DATE_COL}" AS dt,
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
            SELECT * FROM (
                SELECT a._row_id AS rid, f."{METRIC_COL}" AS fee, f."{DATE_COL}" AS dt,
                    ROW_NUMBER() OVER (
                        PARTITION BY a._row_id ORDER BY f._lo DESC
                    ) AS rn
                FROM atomic_ranges a
                JOIN {df_alias} f ON {key_join_af}
                WHERE f._lo IS NOT NULL AND f._lo <= a._lo
            ) t WHERE rn = 1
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

    # -----------------------------------------------------------------
    # 2) NON-NUMERIC ranges: same label-union + exact match as before,
    #    since there's no lower bound to split on.
    # -----------------------------------------------------------------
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

    # Both date columns display the same range label (per spec, rule 1)
    merged["OrderItemValue_Today"] = merged["OrderItemValue"]
    merged["OrderItemValue_Yesterday"] = merged["OrderItemValue"]

    merged["Difference"] = merged["Fee_Today"] - merged["Fee_Yesterday"]
    merged["Variance"] = merged["Difference"].apply(
        lambda x: "" if pd.isna(x) else (x != 0)
    )

    # Final column order & names matching the example sheet exactly
    rename_map = {
        "keyword": "L1 Category",
        "category_name": "L2 Category",
        "seller tier": "seller tier",
        "OrderItemValue_Today": "Order Item Value_Today (INR)",
        "Fee_Today": "Fee charged_Today (INR)",
        "OrderItemValue_Yesterday": "Order Item Value_Yesterday (INR)",
        "Fee_Yesterday": "Fee charged_Yesterday (INR)",
        "Range_Source": "Range Source",
    }
    merged = merged.rename(columns=rename_map)

    final_cols = [
        "L1 Category", "L2 Category", "seller tier",
        "Order Item Value_Today (INR)", "Fee charged_Today (INR)",
        "Order Item Value_Yesterday (INR)", "Fee charged_Yesterday (INR)",
        "Difference", "Variance",
        "Range Source",   # Both / Today only / Yesterday only
    ]
    return merged[final_cols]


# ---------------------------------------------------------------------------
# Excel styling / output
# ---------------------------------------------------------------------------
def style_and_write(df, output_path, sheet_name="comparison"):
    YELLOW = "FFF2CC"
    thin = Side(style="thin", color="BFBFBF")
    border = Border(left=thin, right=thin, top=thin, bottom=thin)
    bold_center = Alignment(horizontal="center", vertical="center")

    with pd.ExcelWriter(output_path, engine="openpyxl") as writer:
        df.to_excel(writer, sheet_name=sheet_name, index=False)
        ws = writer.sheets[sheet_name]

        for cell in ws[1]:
            cell.font = Font(bold=True)
            cell.alignment = bold_center
            cell.border = border

        var_col_idx = list(df.columns).index("Variance") + 1
        max_row, max_col = ws.max_row, ws.max_column
        for row_idx in range(2, max_row + 1):
            is_true = ws.cell(row=row_idx, column=var_col_idx).value is True
            for col_idx in range(1, max_col + 1):
                cell = ws.cell(row=row_idx, column=col_idx)
                cell.border = border
                if is_true:
                    cell.fill = PatternFill(start_color=YELLOW, end_color=YELLOW, fill_type="solid")

        for col_idx, col_name in enumerate(df.columns, start=1):
            sample = df[col_name].astype(str).tolist()[:200]
            def safe_len(value):
                try:
                    if pd.isna(value):
                        return 0
                except Exception:
                    pass
                return len(str(value))

            max_len = max([len(str(col_name))] + [safe_len(s) for s in sample])
            ws.column_dimensions[get_column_letter(col_idx)].width = min(max_len + 2, 34)

        ws.freeze_panes = "A2"


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------
def main():
    print(f"Loading YESTERDAY: {OLD_FILE} [{SHEET_NAME}]")
    old_df = load_sheet(OLD_FILE, SHEET_NAME)
    print(f"Loading TODAY:     {NEW_FILE} [{SHEET_NAME}]")
    new_df = load_sheet(NEW_FILE, SHEET_NAME)

    required = KEY_COLS + [PRICE_COL, METRIC_COL]
    missing_old = [c for c in required if c not in old_df.columns]
    missing_new = [c for c in required if c not in new_df.columns]
    if missing_old or missing_new:
        print(f"Missing columns - old: {missing_old}, new: {missing_new}")
        raise SystemExit(1)

    con = duckdb.connect()
    result = build_comparison(con, old_df, new_df)

    n_variance = (result["Variance"] == True).sum()
    n_today_only = (result["Range Source"] == "Today only").sum()
    n_yesterday_only = (result["Range Source"] == "Yesterday only").sum()
    n_both = (result["Range Source"] == "Both").sum()
    print(f"Rows: {len(result)} "
          f"(Both={n_both}, Today only={n_today_only}, Yesterday only={n_yesterday_only}), "
          f"changed: {n_variance}")

    style_and_write(result, OUTPUT_FILE)
    print(f"\nDone. Output saved to: {OUTPUT_FILE}")

    # Marker lines the .bat file parses - do not remove/reformat these.
    print(f"OUTPUT_FILE={OUTPUT_FILE}")
    print(f"TODAY={TODAY_STR}")
    print(f"YESTERDAY={YESTERDAY_STR}")


if __name__ == "__main__":
    main()