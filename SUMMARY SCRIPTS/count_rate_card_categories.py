#!/usr/bin/env python3
"""
qa_l3_vs_fixedfee_l1_excel.py

Compares distinct `l3` categories from the products/analytics DuckDB file
against distinct `l1_category` values from the same-date fixed fee DuckDB file:

    fixed_fee_<YYYYMMDD>.duckdb

The comparison is normalized:
    - trim
    - collapse internal whitespace
    - lowercase matching

Output:
    Excel file with Summary / Full Comparison / Matched / only lists.

Usage:
    python qa_l3_vs_fixedfee_l1_excel.py 20260810

Optional:
    python qa_l3_vs_fixedfee_l1_excel.py 20260810 products
    python qa_l3_vs_fixedfee_l1_excel.py 20260810 products qa_report.xlsx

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


def fail(msg: str):
    print(f"ERROR: {msg}", file=sys.stderr)
    sys.exit(1)


def clean_text(value) -> str:
    """
    Trim and collapse whitespace, but preserve original case for display.
    """
    if value is None:
        return ""
    s = str(value).strip()
    s = re.sub(r"\s+", " ", s)
    return s


def date_str_to_iso(date_str: str) -> str:
    """20260810 -> 2026-08-10"""
    return f"{date_str[0:4]}-{date_str[4:6]}-{date_str[6:8]}"


def qident(name: str) -> str:
    """
    Quote a DuckDB identifier safely.
    """
    return '"' + str(name).replace('"', '""') + '"'


def get_table_names(con) -> list:
    """
    Return table names available in the DuckDB file.
    """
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
    """
    Return column names for a table.
    """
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


def fetch_distinct_display_values(con, sql: str, params: list = None) -> dict:
    """
    Run query and return:

        {
            normalized_lowercase_value: original_cleaned_display_value
        }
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


def get_products_l3(date_str: str, preferred_table: str = None):
    """
    Get distinct products L3 categories from analytics/products DuckDB.

    Uses:
        - l3 column if available
        - otherwise extracts 3rd pipe segment from category_name if available

    If scraped_date/date column exists, filters by that date.
    """
    if not DUCKDB_DIR or not DUCKDB_FILE:
        fail("DUCKDB_DIR and DUCKDB_FILE must be set in .env")

    db_path = os.path.join(DUCKDB_DIR, DUCKDB_FILE)

    if not os.path.exists(db_path):
        raise FileNotFoundError(
            f"Products/analytics DuckDB file not found: {db_path}"
        )

    con = duckdb.connect(db_path, read_only=True)

    try:
        table_name = find_products_table(con, date_str, preferred_table)
        cols = get_columns(con, table_name)

        # Case-insensitive column lookup.
        col_map = {c.lower(): c for c in cols}

        l3_column_candidates = [
            "l3",
            "l3_category",
            "product_l3",
            "level3",
            "category_l3",
        ]

        l3_col = None
        for candidate in l3_column_candidates:
            if candidate in col_map:
                l3_col = col_map[candidate]
                break

        if l3_col:
            value_expr = qident(l3_col)
            source_col = f"products.{l3_col}"

        elif "category_name" in col_map:
            cat = qident(col_map["category_name"])

            # Extract 3rd pipe segment.
            # Example: "A | B | C" -> "C"
            value_expr = f"NULLIF(TRIM(split_part({cat}, '|', 3)), '')"
            source_col = "products.category_name -> 3rd pipe segment"

        else:
            raise RuntimeError(
                f"Table {table_name} has neither an 'l3' column nor a 'category_name' column."
            )

        date_col = None
        for candidate in (
            "scraped_date",
            "date",
            "scraped_on",
            "report_date",
        ):
            if candidate in col_map:
                date_col = col_map[candidate]
                break

        where_parts = []
        params = []

        if date_col:
            where_parts.append(
                f"TRY_CAST({qident(date_col)} AS DATE) = CAST(? AS DATE)"
            )
            params.append(date_str_to_iso(date_str))

        where_sql = (
            f" WHERE {' AND '.join(where_parts)}"
            if where_parts
            else ""
        )

        sql = f"""
            SELECT {value_expr} AS val
            FROM {qident(table_name)}
            {where_sql}
        """

        values = fetch_distinct_display_values(con, sql, params)

        meta = {
            "db": db_path,
            "table": table_name,
            "source_col": source_col,
            "date_col": date_col or "",
        }

        return values, meta

    finally:
        con.close()


def get_fixed_fee_l1(date_str: str):
    """
    Get distinct Fixed Fee L1 categories.

    Preferred source:
        1. l1_category
        2. keyword
        3. category_name split before pipe

    This uses COALESCE so it will prefer l1_category when non-empty,
    then keyword, then category_name split.
    """
    if not FIXED_FEE_DUCKDB_DIR:
        fail("FIXED_FEE_DUCKDB_DIR or RATE_CARD_DUCKDB_PATH must be set in .env")

    db_path = os.path.join(
        FIXED_FEE_DUCKDB_DIR,
        f"fixed_fee_{date_str}.duckdb"
    )

    if not os.path.exists(db_path):
        # Convenience fallback if env var already points directly to a duckdb file.
        if (
            os.path.isfile(FIXED_FEE_DUCKDB_DIR)
            and FIXED_FEE_DUCKDB_DIR.lower().endswith(".duckdb")
        ):
            db_path = FIXED_FEE_DUCKDB_DIR
        else:
            raise FileNotFoundError(
                f"Fixed Fee DuckDB file not found: {db_path}"
            )

    con = duckdb.connect(db_path, read_only=True)

    try:
        tables = get_table_names(con)

        table_name = next(
            (t for t in tables if t.lower() == "data"),
            None
        )

        if table_name is None:
            if len(tables) == 1:
                table_name = tables[0]
            else:
                raise RuntimeError(
                    f"'data' table not found in {db_path}. "
                    f"Available tables: {', '.join(sorted(tables))}"
                )

        cols = get_columns(con, table_name)

        # Case-insensitive column lookup.
        col_map = {c.lower(): c for c in cols}

        expr_parts = []
        labels = []

        if "l1_category" in col_map:
            col = col_map["l1_category"]
            expr_parts.append(
                f"NULLIF(TRIM(CAST({qident(col)} AS VARCHAR)), '')"
            )
            labels.append(f"fixed_fee.{col}")

        if "keyword" in col_map:
            col = col_map["keyword"]
            expr_parts.append(
                f"NULLIF(TRIM(CAST({qident(col)} AS VARCHAR)), '')"
            )
            labels.append(f"fixed_fee.{col}")

        if "category_name" in col_map:
            col = col_map["category_name"]
            expr_parts.append(
                f"NULLIF(TRIM(CAST(split_part({qident(col)}, '|', 1) AS VARCHAR)), '')"
            )
            labels.append("fixed_fee.category_name split before pipe")

        if not expr_parts:
            raise RuntimeError(
                f"Table {table_name} has no l1_category, keyword, or category_name column."
            )

        value_expr = (
            f"COALESCE({', '.join(expr_parts)})"
            if len(expr_parts) > 1
            else expr_parts[0]
        )

        sql = f"""
            SELECT {value_expr} AS val
            FROM {qident(table_name)}
        """

        values = fetch_distinct_display_values(con, sql, [])

        meta = {
            "db": db_path,
            "table": table_name,
            "source_col": " -> ".join(labels),
        }

        return values, meta

    finally:
        con.close()


def write_excel_report(
    out_path: str,
    date_str: str,
    products: dict,
    fixed_fee: dict,
    products_meta: dict,
    fixed_fee_meta: dict,
) -> dict:
    """
    Write Excel report and return count summary.
    """
    product_keys = set(products.keys())
    fixed_keys = set(fixed_fee.keys())

    matched = product_keys & fixed_keys
    only_products = product_keys - fixed_keys
    only_fixed_fee = fixed_keys - product_keys
    all_keys = product_keys | fixed_keys

    def display_for(key: str) -> str:
        return products.get(key) or fixed_fee.get(key) or key

    full_rows = []

    for key in sorted(all_keys, key=lambda k: display_for(k).lower()):
        in_products = key in product_keys
        in_fixed = key in fixed_keys

        if in_products and in_fixed:
            status = "Matched"
        elif in_products:
            status = "Only in products L3"
        else:
            status = "Only in fixed fee L1"

        full_rows.append(
            {
                "category": display_for(key),
                "normalized_category": key,
                "in_products_l3": "Yes" if in_products else "No",
                "in_fixed_fee_l1": "Yes" if in_fixed else "No",
                "status": status,
                "products_l3_value": products.get(key, ""),
                "fixed_fee_l1_value": fixed_fee.get(key, ""),
            }
        )

    full_columns = [
        "category",
        "normalized_category",
        "in_products_l3",
        "in_fixed_fee_l1",
        "status",
        "products_l3_value",
        "fixed_fee_l1_value",
    ]

    full_df = pd.DataFrame(full_rows, columns=full_columns)

    matched_df = full_df[full_df["status"] == "Matched"].copy()
    only_products_df = full_df[
        full_df["status"] == "Only in products L3"
    ].copy()
    only_fixed_fee_df = full_df[
        full_df["status"] == "Only in fixed fee L1"
    ].copy()

    match_rate_products = (
        len(matched) / len(product_keys) * 100.0
        if product_keys
        else 0.0
    )

    match_rate_fixed = (
        len(matched) / len(fixed_keys) * 100.0
        if fixed_keys
        else 0.0
    )

    summary_rows = [
        ("Report generated at", datetime.now().strftime("%Y-%m-%d %H:%M:%S")),
        ("Date", date_str_to_iso(date_str)),
        ("Products DuckDB file", products_meta.get("db", "")),
        ("Products table", products_meta.get("table", "")),
        ("Products category field", products_meta.get("source_col", "")),
        (
            "Products date filter column",
            products_meta.get("date_col", "") or "None",
        ),
        ("Fixed Fee DuckDB file", fixed_fee_meta.get("db", "")),
        ("Fixed Fee table", fixed_fee_meta.get("table", "")),
        ("Fixed Fee category field", fixed_fee_meta.get("source_col", "")),
        ("Distinct products L3 categories", len(product_keys)),
        ("Distinct fixed fee L1 categories", len(fixed_keys)),
        ("Matched categories", len(matched)),
        ("Only in products L3", len(only_products)),
        ("Only in fixed fee L1", len(only_fixed_fee)),
        ("Match rate vs products L3", f"{match_rate_products:.2f}%"),
        ("Match rate vs fixed fee L1", f"{match_rate_fixed:.2f}%"),
        ("Excel file", out_path),
    ]

    summary_df = pd.DataFrame(summary_rows, columns=["Metric", "Value"])

    try:
        with pd.ExcelWriter(out_path, engine="openpyxl") as writer:
            summary_df.to_excel(writer, sheet_name="Summary", index=False)
            full_df.to_excel(writer, sheet_name="Full Comparison", index=False)
            matched_df.to_excel(writer, sheet_name="Matched", index=False)
            only_products_df.to_excel(
                writer,
                sheet_name="Only Products L3",
                index=False
            )
            only_fixed_fee_df.to_excel(
                writer,
                sheet_name="Only Fixed Fee L1",
                index=False
            )

            # Basic formatting
            for ws in writer.book.worksheets:
                ws.freeze_panes = "A2"

                for col in ws.columns:
                    max_len = 0
                    col_letter = col[0].column_letter

                    for cell in col:
                        if cell.value is not None:
                            max_len = max(max_len, len(str(cell.value)))

                    ws.column_dimensions[col_letter].width = min(
                        max(max_len + 2, 12),
                        80
                    )

    except (ImportError, ModuleNotFoundError):
        fail("Missing Excel writer dependency. Install with: pip install openpyxl")

    return {
        "products": len(product_keys),
        "fixed_fee": len(fixed_keys),
        "matched": len(matched),
        "only_products": len(only_products),
        "only_fixed_fee": len(only_fixed_fee),
    }


def main():
    if len(sys.argv) < 2:
        print(
            "Usage: python qa_l3_vs_fixedfee_l1_excel.py <YYYYMMDD> "
            "[products_table] [output.xlsx]"
        )
        sys.exit(1)

    date_str = sys.argv[1]

    if not re.fullmatch(r"\d{8}", date_str):
        fail("Date must be YYYYMMDD, e.g. 20260810")

    preferred_table = (
        sys.argv[2]
        if len(sys.argv) > 2
        else os.getenv("PRODUCTS_TABLE")
    )

    out_path = (
        sys.argv[3]
        if len(sys.argv) > 3
        else f"qa_l3_vs_fixedfee_l1_{date_str}.xlsx"
    )

    print("=" * 80)
    print(f" Products L3 vs Fixed Fee L1 | DATE: {date_str}")
    print("=" * 80)

    products, products_meta = get_products_l3(date_str, preferred_table)
    fixed_fee, fixed_fee_meta = get_fixed_fee_l1(date_str)

    counts = write_excel_report(
        out_path=out_path,
        date_str=date_str,
        products=products,
        fixed_fee=fixed_fee,
        products_meta=products_meta,
        fixed_fee_meta=fixed_fee_meta,
    )

    print(f"Products table              : {products_meta['table']}")
    print(f"Products field              : {products_meta['source_col']}")
    print(f"Fixed Fee table             : {fixed_fee_meta['table']}")
    print(f"Fixed Fee field             : {fixed_fee_meta['source_col']}")
    print(f"Distinct products L3        : {counts['products']}")
    print(f"Distinct fixed fee L1       : {counts['fixed_fee']}")
    print(f"Matched                     : {counts['matched']}")
    print(f"Only in products L3         : {counts['only_products']}")
    print(f"Only in fixed fee L1        : {counts['only_fixed_fee']}")
    print(f"Excel file written          : {out_path}")
    print("=" * 80)


if __name__ == "__main__":
    main()