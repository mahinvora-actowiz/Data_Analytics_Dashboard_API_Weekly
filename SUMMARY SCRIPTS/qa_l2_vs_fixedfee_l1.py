#!/usr/bin/env python3
"""
qa_fixedfee_l1_vs_products_l2_excel.py

Compares fixed fee L1 category against products/analytics L2 category (l2_category).

Usage:
    python qa_fixedfee_l1_vs_products_l2_excel.py 20260810
    python qa_fixedfee_l1_vs_products_l2_excel.py 20260810 products
    python qa_fixedfee_l1_vs_products_l2_excel.py 20260810 products qa_report.xlsx

Env vars:
    DUCKDB_DIR             -> folder containing products/analytics duckdb file
    DUCKDB_FILE            -> products/analytics duckdb filename
    FIXED_FEE_DUCKDB_DIR   -> folder containing fixed_fee_<date>.duckdb files
    RATE_CARD_DUCKDB_PATH  -> fallback for fixed fee folder
    PRODUCTS_TABLE         -> optional default products table name
"""

import os
import re
import sys
from datetime import datetime

try:
    import duckdb
except ImportError:
    print("Missing dependency: pip install duckdb")
    sys.exit(1)

try:
    import pandas as pd
except ImportError:
    print("Missing dependency: pip install pandas openpyxl")
    sys.exit(1)

try:
    from dotenv import load_dotenv
except ImportError:
    print("Missing dependency: pip install python-dotenv")
    sys.exit(1)


load_dotenv()

DUCKDB_DIR = os.getenv("DUCKDB_DIR")
DUCKDB_FILE = os.getenv("DUCKDB_FILE")

FIXED_FEE_DUCKDB_DIR = (
    os.getenv("FIXED_FEE_DUCKDB_DIR")
    or os.getenv("RATE_CARD_DUCKDB_PATH")
)

# Products L2 column candidates
PRODUCTS_L2_COLUMNS = [
    "l2_category", "l2", "product_l2", "level2", "category_l2", "subcategory"
]

# Fixed Fee L1 column candidates
FIXED_FEE_L1_COLUMNS = [
    "l1_category", "l1", "keyword", "category_l1", "category", "main_category"
]


def fail(msg: str):
    print(f"ERROR: {msg}", file=sys.stderr)
    sys.exit(1)


def clean_text(value) -> str:
    """Trim and collapse whitespace, preserving original case for display."""
    if value is None:
        return ""
    s = str(value).strip()
    s = re.sub(r"\s+", " ", s)
    return s


def date_str_to_iso(date_str: str) -> str:
    """20260810 -> 2026-08-10"""
    return f"{date_str[0:4]}-{date_str[4:6]}-{date_str[6:8]}"


def qident(name: str) -> str:
    """Quote a DuckDB identifier safely."""
    return '"' + str(name).replace('"', '""') + '"'


def get_table_names(con) -> list:
    """Return table names available in the DuckDB file."""
    try:
        rows = con.execute(
            """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema NOT IN ('information_schema', 'pg_catalog')
            """
        ).fetchall()

        if rows:
            return [r[0] for r in rows]
    except Exception:
        pass

    try:
        rows = con.execute("SHOW TABLES").fetchall()
        return [r[0] for r in rows]
    except Exception as exc:
        raise RuntimeError(f"Could not list tables: {exc}")


def get_columns(con, table_name: str) -> set:
    """Return column names for a table."""
    try:
        rows = con.execute(
            """
            SELECT column_name
            FROM information_schema.columns
            WHERE table_name = ?
            """,
            [table_name],
        ).fetchall()

        if rows:
            return {r[0] for r in rows}
    except Exception:
        pass

    try:
        rows = con.execute(f"DESCRIBE {qident(table_name)}").fetchall()
        return {r[0] for r in rows}
    except Exception as exc:
        raise RuntimeError(
            f"Could not read columns for table {table_name}: {exc}"
        )


def find_products_table(con, date_str: str, preferred_table: str = None) -> str:
    """Find the products/analytics table."""
    tables = get_table_names(con)

    if not tables:
        raise RuntimeError("No tables found in products/analytics DuckDB file.")

    candidates = []

    if preferred_table:
        candidates.append(preferred_table)

    candidates.extend(
        [
            f"day_{date_str}",
            f"products_{date_str}",
            "products",
            "product_data",
            "items",
            "product",
            "data",
        ]
    )

    table_set = set(tables)

    for candidate in candidates:
        if candidate in table_set:
            return candidate

    lower_map = {t.lower(): t for t in tables}

    for candidate in candidates:
        if candidate.lower() in lower_map:
            return lower_map[candidate.lower()]

    raise RuntimeError(
        "Could not find a products table. "
        f"Tried: {', '.join(candidates)}. "
        f"Available tables: {', '.join(sorted(tables))}"
    )


def find_fixed_fee_table(con, db_path: str) -> str:
    """Find the fixed fee data table (usually named 'data')."""
    tables = get_table_names(con)

    table_name = next((t for t in tables if t.lower() == "data"), None)

    if table_name is None:
        if len(tables) == 1:
            table_name = tables[0]
        else:
            raise RuntimeError(
                f"'data' table not found in {db_path}. "
                f"Available tables: {', '.join(sorted(tables))}"
            )

    return table_name


def find_column(col_map: dict, candidates: list) -> str:
    """Find the first matching column from candidates."""
    for candidate in candidates:
        if candidate in col_map:
            return col_map[candidate]
    return None


def fetch_distinct_values(con, sql: str, params: list = None) -> dict:
    """
    Run query and return:
        { normalized_lowercase_value: original_cleaned_display_value }
    """
    params = params or []
    rows = con.execute(sql, params).fetchall()

    result = {}

    for row in rows:
        display = clean_text(row[0])

        if not display:
            continue

        key = display.lower()

        if key not in result:
            result[key] = display

    return result


def get_products_l2_values(con, table_name: str, date_col: str = None, date_str: str = None):
    """Get distinct L2 category values from products table."""
    cols = get_columns(con, table_name)
    col_map = {c.lower(): c for c in cols}

    l2_col = find_column(col_map, PRODUCTS_L2_COLUMNS)

    if l2_col is None:
        # Fallback: try to extract from category_name pipe-separated
        if "category_name" in col_map:
            cat_col = qident(col_map["category_name"])
            value_expr = f"NULLIF(TRIM(split_part({cat_col}, '|', 2)), '')"
            source_label = "category_name -> pipe segment 2"
        else:
            return {}, "(no L2 column found)"
    else:
        value_expr = qident(l2_col)
        source_label = l2_col

    where_parts = []
    params = []

    if date_col:
        where_parts.append(f"TRY_CAST({qident(date_col)} AS DATE) = CAST(? AS DATE)")
        params.append(date_str_to_iso(date_str))

    where_sql = f" WHERE {' AND '.join(where_parts)}" if where_parts else ""

    sql = f"""
        SELECT {value_expr} AS val
        FROM {qident(table_name)}
        {where_sql}
    """

    values = fetch_distinct_values(con, sql, params)
    return values, source_label


def get_fixed_fee_l1_values(con, table_name: str):
    """Get distinct L1 category values from fixed fee table."""
    cols = get_columns(con, table_name)
    col_map = {c.lower(): c for c in cols}

    l1_col = find_column(col_map, FIXED_FEE_L1_COLUMNS)

    if l1_col is None:
        return {}, "(no L1 column found)"

    value_expr = qident(l1_col)

    sql = f"""
        SELECT {value_expr} AS val
        FROM {qident(table_name)}
    """

    values = fetch_distinct_values(con, sql, [])
    return values, l1_col


def build_comparison_dataframe(products_values: dict, fixed_values: dict) -> pd.DataFrame:
    """Build comparison DataFrame with Status column."""
    product_keys = set(products_values.keys())
    fixed_keys = set(fixed_values.keys())
    all_keys = product_keys | fixed_keys

    def display_for(key: str) -> str:
        return products_values.get(key) or fixed_values.get(key) or key

    rows = []
    for key in sorted(all_keys, key=lambda k: display_for(k).lower()):
        in_products = key in product_keys
        in_fixed = key in fixed_keys

        if in_products and in_fixed:
            status = "Matched"
        elif in_products:
            status = "Only in products"
        else:
            status = "Only in fixed fee"

        rows.append(
            {
                "Category": display_for(key),
                "Normalized_Key": key,
                "In_Products_L2": "Yes" if in_products else "No",
                "In_FixedFee_L1": "Yes" if in_fixed else "No",
                "Status": status,
                "Products_L2_Value": products_values.get(key, ""),
                "FixedFee_L1_Value": fixed_values.get(key, ""),
            }
        )

    columns = [
        "Category",
        "Normalized_Key",
        "In_Products_L2",
        "In_FixedFee_L1",
        "Status",
        "Products_L2_Value",
        "FixedFee_L1_Value",
    ]
    return pd.DataFrame(rows, columns=columns)


def write_excel_report(out_path: str, date_str: str, products_values: dict, 
                       fixed_values: dict, products_meta: dict, fixed_meta: dict) -> dict:
    """
    Write Excel workbook with:
        - Summary sheet
        - Comparison sheet with full details
    """
    df = build_comparison_dataframe(products_values, fixed_values)

    n_products = len(products_values)
    n_fixed = len(fixed_values)
    n_matched = int((df["Status"] == "Matched").sum())
    n_only_products = int((df["Status"] == "Only in products").sum())
    n_only_fixed = int((df["Status"] == "Only in fixed fee").sum())

    match_rate_products = (n_matched / n_products * 100.0) if n_products else 0.0
    match_rate_fixed = (n_matched / n_fixed * 100.0) if n_fixed else 0.0

    summary_rows = [
        ("Report generated at", datetime.now().strftime("%Y-%m-%d %H:%M:%S")),
        ("Date", date_str_to_iso(date_str)),
        ("", ""),
        ("Products L2 Field", products_meta["source_col"]),
        ("Products DuckDB", products_meta["db"]),
        ("Products Table", products_meta["table"]),
        ("Distinct Products L2", n_products),
        ("", ""),
        ("Fixed Fee L1 Field", fixed_meta["source_col"]),
        ("Fixed Fee DuckDB", fixed_meta["db"]),
        ("Fixed Fee Table", fixed_meta["table"]),
        ("Distinct Fixed Fee L1", n_fixed),
        ("", ""),
        ("Matched Categories", n_matched),
        ("Only in Products L2", n_only_products),
        ("Only in Fixed Fee L1", n_only_fixed),
        ("", ""),
        ("Match Rate (Products L2)", f"{match_rate_products:.2f}%"),
        ("Match Rate (Fixed Fee L1)", f"{match_rate_fixed:.2f}%"),
    ]

    summary_df = pd.DataFrame(summary_rows, columns=["Metric", "Value"])

    try:
        with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
            summary_df.to_excel(writer, sheet_name="Summary", index=False)
            df.to_excel(writer, sheet_name="Comparison", index=False)

            for ws in writer.book.worksheets:
                ws.freeze_panes = "A2"
                for col in ws.columns:
                    max_len = 0
                    col_letter = col[0].column_letter
                    for cell in col:
                        if cell.value is not None:
                            max_len = max(max_len, len(str(cell.value)))
                    ws.column_dimensions[col_letter].width = min(max(max_len + 2, 12), 80)

    except (ImportError, ModuleNotFoundError):
        fail("Missing Excel writer dependency. Install with: pip install openpyxl")

    return {
        "products_count": n_products,
        "fixed_count": n_fixed,
        "matched": n_matched,
        "only_products": n_only_products,
        "only_fixed": n_only_fixed,
        "match_rate_products": f"{match_rate_products:.2f}%",
        "match_rate_fixed": f"{match_rate_fixed:.2f}%",
    }


def main():
    if len(sys.argv) < 2:
        print(
            "Usage: python qa_fixedfee_l1_vs_products_l2_excel.py <YYYYMMDD> "
            "[products_table] [output.xlsx]"
        )
        sys.exit(1)

    date_str = sys.argv[1]

    if not re.fullmatch(r"\d{8}", date_str):
        fail("Date must be YYYYMMDD, e.g. 20260810")

    preferred_table = sys.argv[2] if len(sys.argv) > 2 else os.getenv("PRODUCTS_TABLE")
    out_path = (
        sys.argv[3]
        if len(sys.argv) > 3
        else f"qa_fixedfee_l1_vs_products_l2_{date_str}.xlsx"
    )

    print("=" * 80)
    print(" Fixed Fee L1 vs Products L2 (l2_category) Comparison")
    print(f" Date: {date_str} ({date_str_to_iso(date_str)})")
    print("=" * 80)

    if not DUCKDB_DIR or not DUCKDB_FILE:
        fail("DUCKDB_DIR and DUCKDB_FILE must be set in .env")

    if not FIXED_FEE_DUCKDB_DIR:
        fail("FIXED_FEE_DUCKDB_DIR or RATE_CARD_DUCKDB_PATH must be set in .env")

    # Load Products L2
    products_db_path = os.path.join(DUCKDB_DIR, DUCKDB_FILE)
    if not os.path.exists(products_db_path):
        raise FileNotFoundError(f"Products DuckDB file not found: {products_db_path}")

    con_products = duckdb.connect(products_db_path, read_only=True)
    try:
        products_table = find_products_table(con_products, date_str, preferred_table)
        cols = get_columns(con_products, products_table)
        col_map = {c.lower(): c for c in cols}

        date_col = None
        for candidate in ("scraped_date", "date", "scraped_on", "report_date"):
            if candidate in col_map:
                date_col = col_map[candidate]
                break

        products_values, products_source = get_products_l2_values(
            con_products, products_table, date_col=date_col, date_str=date_str
        )
        products_meta = {
            "db": products_db_path,
            "table": products_table,
            "source_col": products_source,
        }
    finally:
        con_products.close()

    # Load Fixed Fee L1
    fixed_db_path = os.path.join(FIXED_FEE_DUCKDB_DIR, f"fixed_fee_{date_str}.duckdb")
    if not os.path.exists(fixed_db_path):
        if (
            os.path.isfile(FIXED_FEE_DUCKDB_DIR)
            and FIXED_FEE_DUCKDB_DIR.lower().endswith(".duckdb")
        ):
            fixed_db_path = FIXED_FEE_DUCKDB_DIR
        else:
            raise FileNotFoundError(f"Fixed Fee DuckDB file not found: {fixed_db_path}")

    con_fixed = duckdb.connect(fixed_db_path, read_only=True)
    try:
        fixed_table = find_fixed_fee_table(con_fixed, fixed_db_path)
        fixed_values, fixed_source = get_fixed_fee_l1_values(con_fixed, fixed_table)
        fixed_meta = {
            "db": fixed_db_path,
            "table": fixed_table,
            "source_col": fixed_source,
        }
    finally:
        con_fixed.close()

    print(f"\nProducts L2 field: {products_meta['source_col']}")
    print(f"  Table: {products_meta['table']}")
    print(f"  Distinct values: {len(products_values)}")

    print(f"\nFixed Fee L1 field: {fixed_meta['source_col']}")
    print(f"  Table: {fixed_meta['table']}")
    print(f"  Distinct values: {len(fixed_values)}")

    print("\n" + "-" * 80)

    summary = write_excel_report(
        out_path, date_str, products_values, fixed_values, products_meta, fixed_meta
    )

    print(f"\nMatched:              {summary['matched']}")
    print(f"Only in Products L2:  {summary['only_products']}")
    print(f"Only in Fixed Fee L1: {summary['only_fixed']}")
    print(f"\nMatch Rate (Products L2):  {summary['match_rate_products']}")
    print(f"Match Rate (Fixed Fee L1): {summary['match_rate_fixed']}")

    print("\n" + "-" * 80)
    print(f"Excel report written: {out_path}")
    print("=" * 80)


if __name__ == "__main__":
    main()