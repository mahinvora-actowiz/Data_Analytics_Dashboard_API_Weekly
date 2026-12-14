#!/usr/bin/env python3
"""
qa_l1l4_vs_fixedfee_l1l2_excel.py

Compares products/analytics category levels L1, L2, L3, L4 against
fixed fee category levels L1, L2 (all 8 level combinations), for a
given date:

    products/analytics DuckDB  -> columns for l1 / l2 / l3 / l4
    fixed_fee_<YYYYMMDD>.duckdb -> columns for l1 / l2

Comparison is normalized:
    - trim
    - collapse internal whitespace
    - lowercase matching

Output (single Excel workbook):
    - Summary                    -> counts + match rate for all 8 pairs
    - P_L1_vs_F_L1 ... P_L4_vs_F_L2  (8 sheets)
        each sheet = full comparison table with a Status column
        (Matched / Only in products / Only in fixed fee), so it plays
        the same role the old Matched / Only-X sheets used to play,
        without exploding into 32+ tabs.

Usage:
    python qa_l1l4_vs_fixedfee_l1l2_excel.py 20260810
    python qa_l1l4_vs_fixedfee_l1l2_excel.py 20260810 products
    python qa_l1l4_vs_fixedfee_l1l2_excel.py 20260810 products qa_report.xlsx

Env vars:
    DUCKDB_DIR             -> folder containing products/analytics duckdb file
    DUCKDB_FILE            -> products/analytics duckdb filename

    FIXED_FEE_DUCKDB_DIR   -> folder containing fixed_fee_<date>.duckdb files
                              optional; falls back to RATE_CARD_DUCKDB_PATH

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

# Column name candidates per level. Extend these if your schema uses
# different names -- everything is matched case-insensitively.
PRODUCTS_LEVEL_COLUMNS = {
    1: ["l1", "l1_category", "product_l1", "level1", "category_l1"],
    2: ["l2", "l2_category", "product_l2", "level2", "category_l2"],
    3: ["l3", "l3_category", "product_l3", "level3", "category_l3"],
    4: ["l4", "l4_category", "product_l4", "level4", "category_l4"],
}

FIXED_FEE_LEVEL_COLUMNS = {
    1: ["l1_category", "l1", "keyword", "category_l1"],
    2: ["l2_category", "l2", "sub_category", "subcategory", "category_l2"],
}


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
    """
    Find the products/analytics table.

    Priority:
        1. preferred_table passed via CLI/env
        2. day_<date>
        3. products_<date>
        4. products
        5. product_data
        6. items
        7. product
        8. data
    """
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


def fetch_distinct_display_values(con, sql: str, params: list = None) -> dict:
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


def build_value_expr(col_map: dict, level: int, level_columns: dict, pipe_part: int):
    """
    Given a table's col_map (lowercase -> actual name), find the best
    column expression for the requested level:
        1. an explicit level column (e.g. l2, l2_category, ...)
        2. fallback: Nth pipe-separated segment of category_name
    Returns (value_expr_sql, source_label) or (None, None) if nothing found.
    """
    for candidate in level_columns.get(level, []):
        if candidate in col_map:
            col = col_map[candidate]
            return qident(col), f"{col}"

    if "category_name" in col_map:
        cat = qident(col_map["category_name"])
        expr = f"NULLIF(TRIM(split_part({cat}, '|', {pipe_part})), '')"
        return expr, f"category_name -> pipe segment {pipe_part}"

    return None, None


def get_products_level(con, table_name: str, level: int, date_col: str = None, date_str: str = None):
    """Get distinct display values for one products category level."""
    cols = get_columns(con, table_name)
    col_map = {c.lower(): c for c in cols}

    value_expr, source_label = build_value_expr(
        col_map, level, PRODUCTS_LEVEL_COLUMNS, pipe_part=level
    )

    if value_expr is None:
        return {}, f"(no L{level} column or category_name found)"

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

    values = fetch_distinct_display_values(con, sql, params)
    return values, f"products.{source_label}"


def get_fixed_fee_level(con, table_name: str, level: int):
    """Get distinct display values for one fixed fee category level."""
    cols = get_columns(con, table_name)
    col_map = {c.lower(): c for c in cols}

    value_expr, source_label = build_value_expr(
        col_map, level, FIXED_FEE_LEVEL_COLUMNS, pipe_part=level
    )

    if value_expr is None:
        return {}, f"(no L{level} column or category_name found)"

    sql = f"""
        SELECT {value_expr} AS val
        FROM {qident(table_name)}
    """

    values = fetch_distinct_display_values(con, sql, [])
    return values, f"fixed_fee.{source_label}"


def load_all_products_levels(date_str: str, preferred_table: str = None):
    """Open products DuckDB once, extract L1-L4, return dict[level] = (values, meta)."""
    if not DUCKDB_DIR or not DUCKDB_FILE:
        fail("DUCKDB_DIR and DUCKDB_FILE must be set in .env")

    db_path = os.path.join(DUCKDB_DIR, DUCKDB_FILE)

    if not os.path.exists(db_path):
        raise FileNotFoundError(f"Products/analytics DuckDB file not found: {db_path}")

    con = duckdb.connect(db_path, read_only=True)

    try:
        table_name = find_products_table(con, date_str, preferred_table)
        cols = get_columns(con, table_name)
        col_map = {c.lower(): c for c in cols}

        date_col = None
        for candidate in ("scraped_date", "date", "scraped_on", "report_date"):
            if candidate in col_map:
                date_col = col_map[candidate]
                break

        results = {}
        for level in (1, 2, 3, 4):
            values, source_label = get_products_level(
                con, table_name, level, date_col=date_col, date_str=date_str
            )
            results[level] = {
                "values": values,
                "meta": {
                    "db": db_path,
                    "table": table_name,
                    "source_col": source_label,
                    "date_col": date_col or "",
                },
            }

        return results

    finally:
        con.close()


def load_all_fixed_fee_levels(date_str: str):
    """Open fixed fee DuckDB once, extract L1-L2, return dict[level] = (values, meta)."""
    if not FIXED_FEE_DUCKDB_DIR:
        fail("FIXED_FEE_DUCKDB_DIR or RATE_CARD_DUCKDB_PATH must be set in .env")

    db_path = os.path.join(FIXED_FEE_DUCKDB_DIR, f"fixed_fee_{date_str}.duckdb")

    if not os.path.exists(db_path):
        if (
            os.path.isfile(FIXED_FEE_DUCKDB_DIR)
            and FIXED_FEE_DUCKDB_DIR.lower().endswith(".duckdb")
        ):
            db_path = FIXED_FEE_DUCKDB_DIR
        else:
            raise FileNotFoundError(f"Fixed Fee DuckDB file not found: {db_path}")

    con = duckdb.connect(db_path, read_only=True)

    try:
        table_name = find_fixed_fee_table(con, db_path)

        results = {}
        for level in (1, 2):
            values, source_label = get_fixed_fee_level(con, table_name, level)
            results[level] = {
                "values": values,
                "meta": {
                    "db": db_path,
                    "table": table_name,
                    "source_col": source_label,
                },
            }

        return results

    finally:
        con.close()


def build_pair_comparison(products_values: dict, fixed_values: dict) -> pd.DataFrame:
    """Build a full comparison DataFrame (with Status column) for one level pair."""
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
                "category": display_for(key),
                "normalized_category": key,
                "in_products": "Yes" if in_products else "No",
                "in_fixed_fee": "Yes" if in_fixed else "No",
                "status": status,
                "products_value": products_values.get(key, ""),
                "fixed_fee_value": fixed_values.get(key, ""),
            }
        )

    columns = [
        "category",
        "normalized_category",
        "in_products",
        "in_fixed_fee",
        "status",
        "products_value",
        "fixed_fee_value",
    ]
    return pd.DataFrame(rows, columns=columns)


def write_excel_report(out_path: str, date_str: str, products_levels: dict, fixed_levels: dict) -> list:
    """
    Write one workbook with:
        - Summary sheet (counts + match rate for all 8 pairs)
        - One sheet per pair: P_L{p}_vs_F_L{f}

    Returns list of per-pair summary dicts (for console printing).
    """
    pair_summaries = []
    pair_frames = {}

    for p_level in (1, 2, 3, 4):
        products_values = products_levels[p_level]["values"]

        for f_level in (1, 2):
            fixed_values = fixed_levels[f_level]["values"]

            df = build_pair_comparison(products_values, fixed_values)
            pair_frames[(p_level, f_level)] = df

            n_products = len(products_values)
            n_fixed = len(fixed_values)
            n_matched = int((df["status"] == "Matched").sum())
            n_only_products = int((df["status"] == "Only in products").sum())
            n_only_fixed = int((df["status"] == "Only in fixed fee").sum())

            match_rate_products = (n_matched / n_products * 100.0) if n_products else 0.0
            match_rate_fixed = (n_matched / n_fixed * 100.0) if n_fixed else 0.0

            pair_summaries.append(
                {
                    "pair": f"L{p_level} vs F-L{f_level}",
                    "products_field": products_levels[p_level]["meta"]["source_col"],
                    "fixed_fee_field": fixed_levels[f_level]["meta"]["source_col"],
                    "distinct_products": n_products,
                    "distinct_fixed_fee": n_fixed,
                    "matched": n_matched,
                    "only_products": n_only_products,
                    "only_fixed_fee": n_only_fixed,
                    "match_rate_products": f"{match_rate_products:.2f}%",
                    "match_rate_fixed_fee": f"{match_rate_fixed:.2f}%",
                }
            )

    summary_meta_rows = [
        ("Report generated at", datetime.now().strftime("%Y-%m-%d %H:%M:%S")),
        ("Date", date_str_to_iso(date_str)),
        ("Products DuckDB file", products_levels[1]["meta"]["db"]),
        ("Products table", products_levels[1]["meta"]["table"]),
        ("Products date filter column", products_levels[1]["meta"]["date_col"] or "None"),
        ("Fixed Fee DuckDB file", fixed_levels[1]["meta"]["db"]),
        ("Fixed Fee table", fixed_levels[1]["meta"]["table"]),
        ("Excel file", out_path),
    ]
    summary_meta_df = pd.DataFrame(summary_meta_rows, columns=["Metric", "Value"])
    summary_counts_df = pd.DataFrame(pair_summaries)

    try:
        with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
            summary_meta_df.to_excel(
                writer, sheet_name="Summary", index=False, startrow=0
            )
            summary_counts_df.to_excel(
                writer,
                sheet_name="Summary",
                index=False,
                startrow=len(summary_meta_rows) + 2,
            )

            for (p_level, f_level), df in pair_frames.items():
                sheet_name = f"P_L{p_level}_vs_F_L{f_level}"  # <= 31 chars, safe
                df.to_excel(writer, sheet_name=sheet_name, index=False)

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

    return pair_summaries


def main():
    if len(sys.argv) < 2:
        print(
            "Usage: python qa_l1l4_vs_fixedfee_l1l2_excel.py <YYYYMMDD> "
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
        else f"qa_l1l4_vs_fixedfee_l1l2_{date_str}.xlsx"
    )

    print("=" * 80)
    print(f" Products L1-L4 vs Fixed Fee L1-L2 | DATE: {date_str}")
    print("=" * 80)

    products_levels = load_all_products_levels(date_str, preferred_table)
    fixed_levels = load_all_fixed_fee_levels(date_str)

    for level in (1, 2, 3, 4):
        n = len(products_levels[level]["values"])
        print(f"Products L{level:<2} field: {products_levels[level]['meta']['source_col']:<45} distinct={n}")

    for level in (1, 2):
        n = len(fixed_levels[level]["values"])
        print(f"Fixed Fee L{level:<2} field: {fixed_levels[level]['meta']['source_col']:<45} distinct={n}")

    print("-" * 80)

    pair_summaries = write_excel_report(out_path, date_str, products_levels, fixed_levels)

    for s in pair_summaries:
        print(
            f"{s['pair']:<12} matched={s['matched']:<5} "
            f"only_products={s['only_products']:<5} only_fixed_fee={s['only_fixed_fee']:<5} "
            f"match%_products={s['match_rate_products']:<8} match%_fixed={s['match_rate_fixed_fee']}"
        )

    print("-" * 80)
    print(f"Excel file written: {out_path}")
    print("=" * 80)


if __name__ == "__main__":
    main()