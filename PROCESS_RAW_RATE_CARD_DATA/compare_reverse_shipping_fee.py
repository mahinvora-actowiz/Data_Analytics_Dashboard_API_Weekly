"""
compare_reverse_shipping_fee.py
---------------------------------
Builds a merged comparison sheet for the "Reverse Shipping Fee" tab.

    L1 Category | L2 Category | Weight slabs | Weight
    | Price_Today (INR) | Local_Today | Zonal_Today | National_Today
    | Price_Yesterday (INR) | Local_Yesterday | Zonal_Yesterday | National_Yesterday
    | Local Difference | Zonal Difference | National Difference | Variance
    | Range Source

This is the same core algorithm as compare_fixed_fee.py, adapted to this
sheet's shape:

  - The group key is (keyword, category_name, Weight slabs, Weight)
    instead of (keyword, category_name, seller tier). "Weight slabs" and
    "Weight" (e.g. "0kg - 0.5kg" / "For 0kg" / "Every +0.5kg") together
    identify one weight bucket, and are treated as fixed/unique - they
    are NOT split, only matched as-is between files.

  - The range that gets split/aligned is "Price" (not "Order Item
    Value"). In the source data, July has a single Price bracket
    (₹0 - ₹10000000) per weight bucket while August splits that same
    weight bucket into several Price brackets (₹0-₹500, ₹501-₹1000,
    ₹1001-₹10000000). Exactly like Fixed Fee's Order Item Value problem,
    one file's brackets can be a superset/different split of the
    other's, so ranges are rebuilt as an ALIGNED PARTITION per group:

      1. Collect every distinct Price lower bound appearing in EITHER
         file for that (keyword, category_name, Weight slabs, Weight)
         group.
      2. Sort those lower bounds; each consecutive pair defines one
         atomic range [lo_i, lo_(i+1) - 1]. The last atomic range runs
         to the largest upper bound seen anywhere in the group.
      3. Exactly one row per lower bound per group - no overlaps, no
         gaps, and any lower bound that existed in only one file gets
         split into the other file's coverage too.
      4. Each atomic range is tagged Range Source = "Both" / "Today
         only" / "Yesterday only" depending on which file(s) natively
         had that lower bound.

  - There are THREE metrics to carry through per bracket instead of
    one: Local, Zonal, National. For every atomic range, each metric is
    looked up independently against each file's own rate card:
      a. Point-in-range - the file's bracket whose [low, high] contains
         the atomic range's lower bound (tightest one if several).
      b. Else nearest-lower fallback - bracket with the largest low
         <= the atomic range's lower bound.
      c. Else blank (no coverage in that file for that group).

  - Rows whose Price isn't a parseable numeric range are handled
    separately with the old label-based union + exact match.

  - Variance is True if ANY of Local/Zonal/National changed between
    Today and Yesterday for that row (used to highlight the row).

DuckDB does this as set-based SQL - no per-row Python loops.

Date handling
-------------
"Today" / "Yesterday" are computed right here, at import time - same as
the original script. No command-line date arguments, no separate date
file. The only change from the original is the timezone used:

  - "Today"     = current IST calendar date + 1 day
    "Yesterday" = current IST calendar date
    (kept exactly as before - rate card files are named one day ahead
    of the actual run date, intentionally.)
  - Dates are computed against a fixed UTC+5:30 (IST) offset instead of
    the server's own local clock, since the OVH box running this is
    physically in Canada but the business day is India's. IST has no
    DST, so a fixed offset is safe (and avoids needing the `tzdata`
    package on Windows, which plain `datetime.now()` doesn't need but
    `zoneinfo` would).

Config (BASE_NETWORK_PATH, OUTPUT_DIR) is read from environment
variables / a .env file next to this script - see .env.example.

Usage
-----
    python compare_reverse_shipping_fee.py

Output:
    Prints "OUTPUT_FILE=<absolute path>" (plus TODAY=/YESTERDAY=) at the
    end of stdout so the .bat file can pick up exactly where the file
    went and which dates to pass to the insert script.
"""

import os
import re
import sys
from datetime import datetime, timedelta, timezone

import duckdb
import pandas as pd
from openpyxl.styles import PatternFill, Font, Alignment, Border, Side
from openpyxl.utils import get_column_letter
from dotenv import load_dotenv

load_dotenv()

# ---------------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------------
today = datetime.now() -timedelta(days=9) 
yesterday = today - timedelta(days=1)

TODAY_STR = today.strftime("%Y-%m-%d")
YESTERDAY_STR = yesterday.strftime("%Y-%m-%d")

RATE_CARD_BASE_NETWORK_PATH = os.getenv("RATE_CARD_BASE_NETWORK_PATH")
# Where the output xlsx gets written. Defaults to this script's own folder
# so the .bat file always knows where to look without extra config.
OUTPUT_DIR = os.getenv("REVERSE_SHIPPING_FEE_OUTPUT_DIR", os.path.dirname(os.path.abspath(__file__)))
os.makedirs(OUTPUT_DIR, exist_ok=True)

if not RATE_CARD_BASE_NETWORK_PATH:
    raise SystemExit(
        "RATE_CARD_BASE_NETWORK_PATH is not set. Add it to your .env file (see .env.example)."
    )

OLD_FILE = os.path.join(RATE_CARD_BASE_NETWORK_PATH, f"flipkart_rate_card_{YESTERDAY_STR}.xlsx")
NEW_FILE = os.path.join(RATE_CARD_BASE_NETWORK_PATH, f"flipkart_rate_card_{TODAY_STR}.xlsx")
OUTPUT_FILE = os.path.join(OUTPUT_DIR, f"reverse_shipping_fee_{TODAY_STR}_{YESTERDAY_STR}.xlsx")

SHEET_NAME = "Reverse Shipping Fee"
KEY_COLS = ["keyword", "category_name", "Weight slabs", "Weight"]
PRICE_COL = "Price"
METRIC_COLS = ["Local", "Zonal", "National"]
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


# ---------------------------------------------------------------------------
# Core comparison
# ---------------------------------------------------------------------------
def build_comparison(con, old_df, new_df):
    old_df = old_df.copy()
    new_df = new_df.copy()

    for d in (old_df, new_df):
        for m in METRIC_COLS:
            d[m] = d[m].apply(clean_money)

    for d in (old_df, new_df):
        bounds = d[PRICE_COL].map(parse_range_bounds)
        d["_lo"] = bounds.map(lambda t: t[0])
        d["_hi"] = bounds.map(lambda t: t[1])

    con.register("old_df", old_df)
    con.register("new_df", new_df)

    key_sel = ", ".join([f'"{c}"' for c in KEY_COLS])
    key_sel_a = ", ".join([f'a."{c}"' for c in KEY_COLS])
    key_join_af = " AND ".join([f'a."{c}" = f."{c}"' for c in KEY_COLS])
    key_join_am = " AND ".join([f'a."{c}" = m."{c}"' for c in KEY_COLS])

    # -----------------------------------------------------------------
    # Split each file's rows into "numeric range" rows (parseable
    # lo/hi Price, e.g. "₹501 - ₹1000") vs "non-numeric" rows (flat /
    # free text Price labels with nothing to split).
    # -----------------------------------------------------------------
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW new_numeric AS
        SELECT {key_sel}, "{PRICE_COL}" AS range_label, _lo AS lo, _hi AS hi,
               {", ".join([f'"{m}"' for m in METRIC_COLS])}
        FROM new_df WHERE _lo IS NOT NULL AND _hi IS NOT NULL
    """)
    con.execute(f"""
        CREATE OR REPLACE TEMP VIEW old_numeric AS
        SELECT {key_sel}, "{PRICE_COL}" AS range_label, _lo AS lo, _hi AS hi,
               {", ".join([f'"{m}"' for m in METRIC_COLS])}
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
    # 1) NUMERIC ranges: rebuild Price as an aligned partition of atomic
    #    ranges from the union of both files' lower bounds, per
    #    (keyword, category_name, Weight slabs, Weight) group.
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
        metric_select = ", ".join([f'f."{m}" AS {m.lower()}' for m in METRIC_COLS])
        return f"""
        {suffix}_contained AS (
            SELECT * FROM (
                SELECT a._row_id AS rid, {metric_select},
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
                SELECT a._row_id AS rid, {metric_select},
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

    metric_coalesce_today = ", ".join(
        [f'COALESCE(tc.{m.lower()}, tn.{m.lower()}) AS {m}_Today' for m in METRIC_COLS]
    )
    metric_coalesce_yesterday = ", ".join(
        [f'COALESCE(yc.{m.lower()}, yn.{m.lower()}) AS {m}_Yesterday' for m in METRIC_COLS]
    )

    sql_numeric = f"""
    WITH {today_num_ctes},
    {yesterday_num_ctes}
    SELECT
        {key_sel_a},
        '₹' || CAST(a._lo AS BIGINT) || ' - ₹' || CAST(a._hi AS BIGINT) AS PriceValue,
        a._lo AS sort_lo,
        {metric_coalesce_today},
        {metric_coalesce_yesterday},
        a.Range_Source
    FROM atomic_ranges a
    LEFT JOIN tnum_contained tc ON tc.rid = a._row_id
    LEFT JOIN tnum_nearest   tn ON tn.rid = a._row_id
    LEFT JOIN ynum_contained yc ON yc.rid = a._row_id
    LEFT JOIN ynum_nearest   yn ON yn.rid = a._row_id
    """

    # -----------------------------------------------------------------
    # 2) NON-NUMERIC Price rows: label-union + exact match, since
    #    there's no lower bound to split on.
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
        metric_select = ", ".join([f'f."{m}" AS {m.lower()}' for m in METRIC_COLS])
        return f"""
        {suffix}_exact AS (
            SELECT a._row_id AS rid, {metric_select}
            FROM nonnum_union a
            JOIN {df_alias} f ON {key_join_af} AND f."{PRICE_COL}" = a.range_label
        )
        """

    today_nn_ctes = fee_lookup_exact("new_df", "tnn")
    yesterday_nn_ctes = fee_lookup_exact("old_df", "ynn")

    metric_today_nn = ", ".join([f'te.{m.lower()} AS {m}_Today' for m in METRIC_COLS])
    metric_yesterday_nn = ", ".join([f'ye.{m.lower()} AS {m}_Yesterday' for m in METRIC_COLS])

    sql_nonnumeric = f"""
    WITH {today_nn_ctes},
    {yesterday_nn_ctes}
    SELECT
        {key_sel_a},
        a.range_label AS PriceValue,
        CAST(NULL AS DOUBLE) AS sort_lo,
        {metric_today_nn},
        {metric_yesterday_nn},
        a.Range_Source
    FROM nonnum_union a
    LEFT JOIN tnn_exact te ON te.rid = a._row_id
    LEFT JOIN ynn_exact ye ON ye.rid = a._row_id
    """

    sql = f"""
    SELECT * FROM ({sql_numeric})
    UNION ALL
    SELECT * FROM ({sql_nonnumeric})
    ORDER BY {", ".join([f'"{c}"' for c in KEY_COLS])}, sort_lo NULLS LAST, PriceValue
    """
    merged = con.execute(sql).df()

    # Both date columns display the same range label
    merged["PriceValue_Today"] = merged["PriceValue"]
    merged["PriceValue_Yesterday"] = merged["PriceValue"]

    for m in METRIC_COLS:
        merged[f"{m} Difference"] = merged[f"{m}_Today"] - merged[f"{m}_Yesterday"]

    def any_changed(row):
        for m in METRIC_COLS:
            d = row[f"{m} Difference"]
            if pd.isna(d):
                continue
            if d != 0:
                return True
        # if all differences are NaN (no coverage either side), leave blank
        if all(pd.isna(row[f"{m} Difference"]) for m in METRIC_COLS):
            return ""
        return False

    merged["Variance"] = merged.apply(any_changed, axis=1)

    rename_map = {
        "keyword": "L1 Category",
        "category_name": "L2 Category",
        "Weight slabs": "Weight slabs",
        "Weight": "Weight",
        "PriceValue_Today": "Price_Today (INR)",
        "PriceValue_Yesterday": "Price_Yesterday (INR)",
        "Local_Today": "Local_Today (INR)",
        "Zonal_Today": "Zonal_Today (INR)",
        "National_Today": "National_Today (INR)",
        "Local_Yesterday": "Local_Yesterday (INR)",
        "Zonal_Yesterday": "Zonal_Yesterday (INR)",
        "National_Yesterday": "National_Yesterday (INR)",
        "Range_Source": "Range Source",
    }
    merged = merged.rename(columns=rename_map)

    final_cols = [
        "L1 Category", "L2 Category", "Weight slabs", "Weight",
        "Price_Today (INR)", "Local_Today (INR)", "Zonal_Today (INR)", "National_Today (INR)",
        "Price_Yesterday (INR)", "Local_Yesterday (INR)", "Zonal_Yesterday (INR)", "National_Yesterday (INR)",
        "Local Difference", "Zonal Difference", "National Difference",
        "Variance",
        "Range Source",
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

    required = KEY_COLS + [PRICE_COL] + METRIC_COLS
    missing_old = [c for c in required if c not in old_df.columns]
    missing_new = [c for c in required if c not in new_df.columns]
    if missing_old or missing_new:
        print(f"Missing columns - old: {missing_old}, new: {missing_new}")
        sys.exit(1)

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