"""DEPI Books project — file ingestion and Pandas ETL.

Run from the project folder:
    python ingestion_pipeline_updated.py

Or supply another CSV, XLSX, XLS, or JSON source:
    python ingestion_pipeline_updated.py --input path/to/books.csv

All generated datasets and the audit log are placed in ./etl_output/.
The original source dataset is never modified.
"""

from __future__ import annotations

import argparse
import json
import re
from pathlib import Path

import pandas as pd

REQUIRED_COLUMNS = [
    "book_name", "book_price", "availability", "rating", "book_type",
    "sales_date", "quantity_sold", "unit_cost", "total_sales",
    "total_cost", "profit", "profit_margin_pct",
]
FINANCIAL_COLUMNS = ["book_price", "unit_cost", "total_sales", "total_cost", "profit", "profit_margin_pct"]
RATINGS = {"one": 1, "two": 2, "three": 3, "four": 4, "five": 5}
NULL_TOKENS = {"", "n/a", "na", "null", "none", "nan", "?"}


def normalize_text(series: pd.Series) -> pd.Series:
    """Trim, collapse whitespace, and standardize missing-text tokens."""
    s = series.astype("string").str.replace(r"\s+", " ", regex=True).str.strip()
    return s.mask(s.str.casefold().isin(NULL_TOKENS), pd.NA)


def load_source(path: Path) -> pd.DataFrame:
    """Ingest a file. Keep raw values so malformed types can be fixed by ETL."""
    if not path.is_file():
        raise FileNotFoundError(f"Input file does not exist: {path}")
    ext = path.suffix.lower()
    if ext == ".csv":
        df = pd.read_csv(path, encoding="utf-8-sig", dtype="string")
    elif ext in {".xlsx", ".xls"}:
        df = pd.read_excel(path, dtype="string")
    elif ext == ".json":
        df = pd.read_json(path).astype("string")
    else:
        raise ValueError(f"Unsupported extension: {ext}")

    df.columns = (
        pd.Index(df.columns)
        .str.replace("\ufeff", "", regex=False)
        .str.strip()
        .str.lower()
        .str.replace(r"\s+", "_", regex=True)
    )
    if df.columns.duplicated().any():
        raise ValueError("Columns are duplicated after normalization")
    missing_columns = sorted(set(REQUIRED_COLUMNS) - set(df.columns))
    if missing_columns:
        raise ValueError(f"Required columns are missing: {missing_columns}")
    return df


def clean_source(df_raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, dict]:
    """Clean types, fill defensible missing values, de-duplicate full records.

    Critical missing or invalid source fields are quarantined instead of guessed.
    Financial totals are computed from price, quantity, and unit cost.
    """
    df = df_raw.copy()
    df["source_row_number"] = pd.Series(range(2, len(df) + 2), index=df.index, dtype="int64")

    for column in REQUIRED_COLUMNS:
        df[column] = normalize_text(df[column])
    raw_missing_counts = {column: int(df[column].isna().sum()) for column in REQUIRED_COLUMNS}

    # Standardize text categories, dates, numeric values, and sterling prices.
    df["book_name"] = df["book_name"].str.replace(r"\s+", " ", regex=True).str.strip()
    df["book_type"] = df["book_type"].fillna("Unknown")
    availability_lookup = {"in stock": "In stock", "out of stock": "Out of stock"}
    df["availability"] = df["availability"].str.casefold().map(availability_lookup).fillna("Unknown")

    rating_text = df["rating"].str.casefold()
    numeric_rating = pd.to_numeric(rating_text, errors="coerce")
    df["rating"] = numeric_rating.fillna(rating_text.map(RATINGS)).where(lambda x: x.between(1, 5)).astype("Int64")

    # Explicitly strip the original £ symbol and thousands separators.
    price_text = df["book_price"].str.replace("£", "", regex=False).str.replace(",", "", regex=False)
    df["book_price"] = pd.to_numeric(price_text, errors="coerce").round(2)
    for col in ["quantity_sold", "unit_cost", "total_sales", "total_cost", "profit", "profit_margin_pct"]:
        text = df[col].str.replace(",", "", regex=False)
        if col == "profit_margin_pct":
            text = text.str.replace("%", "", regex=False)
        df[col] = pd.to_numeric(text, errors="coerce")

    dates = pd.to_datetime(df["sales_date"], format="%Y-%m-%d", errors="coerce")
    # The expected input format is ISO 8601; do not ambiguously swap day/month.
    df["sales_date"] = dates

    # When total_cost and quantity are known, unit_cost can be recovered reliably.
    recover_cost = (df["unit_cost"].isna() & df["total_cost"].notna() & df["quantity_sold"].gt(0))
    df.loc[recover_cost, "unit_cost"] = (
        df.loc[recover_cost, "total_cost"] / df.loc[recover_cost, "quantity_sold"]
    ).round(2)

    rejection_reasons: dict[int, list[str]] = {}
    for condition, reason in [
        (df["book_name"].isna(), "missing book_name"),
        (df["sales_date"].isna(), "missing or invalid sales_date"),
        (df["book_price"].isna() | df["book_price"].lt(0), "missing or invalid book_price"),
        (df["quantity_sold"].isna() | df["quantity_sold"].le(0) | (df["quantity_sold"] % 1).ne(0),
         "missing or invalid quantity_sold"),
        (df["unit_cost"].isna() | df["unit_cost"].lt(0), "missing or invalid unit_cost"),
    ]:
        for row_idx in df.index[condition.fillna(True)]:
            rejection_reasons.setdefault(int(row_idx), []).append(reason)

    rejected_indexes = list(rejection_reasons)
    rejected = df_raw.loc[rejected_indexes].copy()
    rejected.insert(0, "source_row_number", [int(df.loc[i, "source_row_number"]) for i in rejected_indexes])
    rejected.insert(1, "rejection_reason", ["; ".join(rejection_reasons[i]) for i in rejected_indexes])

    df = df.drop(index=rejected_indexes).copy()
    df["quantity_sold"] = df["quantity_sold"].astype("int64")
    df["unit_cost"] = df["unit_cost"].round(2)

    # De-duplicate exact standardized business records, NOT just repeated book titles.
    # Duplicates with different dates/quantities/prices represent distinct transactions.
    duplicate_key = ["book_name", "book_price", "availability", "rating", "book_type",
                     "sales_date", "quantity_sold", "unit_cost"]
    df["book_name_key"] = df["book_name"].str.casefold()
    normalized_keys = df[duplicate_key].copy()
    normalized_keys["book_name"] = df["book_name_key"]
    duplicate_mask = normalized_keys.duplicated(keep="first")
    duplicates_removed = int(duplicate_mask.sum())
    df = df.loc[~duplicate_mask].copy()

    # Derived financial values are recalculated from the underlying unit fields.
    expected_sales = (df["book_price"] * df["quantity_sold"]).round(2)
    expected_cost = (df["unit_cost"] * df["quantity_sold"]).round(2)
    expected_profit = (expected_sales - expected_cost).round(2)
    expected_margin = (expected_profit.div(expected_sales.where(expected_sales.ne(0))) * 100).round(2)
    old_financials = {c: df[c].copy() for c in ["total_sales", "total_cost", "profit", "profit_margin_pct"]}
    for col, derived in [("total_sales", expected_sales), ("total_cost", expected_cost),
                         ("profit", expected_profit), ("profit_margin_pct", expected_margin)]:
        df[col] = derived
    disagreements = {
        col: int((old_financials[col].notna() & (old_financials[col] - df[col]).abs().gt(.011)).sum())
        for col in old_financials
    }

    df["sales_year"] = df["sales_date"].dt.year.astype("int64")
    df["sales_month"] = df["sales_date"].dt.month.astype("int64")
    df["year_month"] = df["sales_date"].dt.strftime("%Y-%m")
    df["currency_code"] = "GBP"
    df["sale_id"] = range(1, len(df) + 1)  # Generated surrogate IDs, NOT source transaction IDs.

    # Stable keys use title identity; price stays at transaction level (prices can change).
    unique_keys = sorted(df["book_name_key"].unique())
    key_to_id = {key: f"B{i:04d}" for i, key in enumerate(unique_keys, start=1)}
    df["book_id"] = df["book_name_key"].map(key_to_id)
    df["date_id"] = df["sales_date"].dt.strftime("%Y%m%d").astype("int64")

    assert df["sale_id"].is_unique
    assert df["book_price"].notna().all() and df["sales_date"].notna().all()
    assert not df["book_id"].isna().any()

    metrics = {
        "raw_rows": int(len(df_raw)),
        "raw_columns": int(len(df_raw.columns)),
        "raw_missing_values_by_column": raw_missing_counts,
        "rejected_rows_missing_invalid_required_data": len(rejected),
        "recovered_unit_cost_from_total_cost": int(recover_cost.sum()),
        "exact_duplicate_transactions_removed": duplicates_removed,
        "cleaned_rows": int(len(df)),
        "financial_values_corrected_by_column": disagreements,
        "currency": "GBP",
        "cleaned_column_data_types": {c: str(df[c].dtype) for c in df.columns if c != "book_name_key"},
    }
    return df, rejected, metrics


def build_star_schema(cleaned: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Split sales into dimensions/facts; merge dimensions back with validated joins."""
    # Latest observed metadata per book; the book's sale price belongs in fact_sales.
    dim_books = (
        cleaned.sort_values(["sales_date", "source_row_number"])
        .drop_duplicates(subset="book_id", keep="last")
        [["book_id", "book_name", "book_type", "availability", "rating"]]
        .sort_values("book_id")
        .reset_index(drop=True)
    )
    dim_dates = (
        cleaned[["date_id", "sales_date"]]
        .drop_duplicates()
        .sort_values("sales_date")
        .reset_index(drop=True)
    )
    dim_dates["year"] = dim_dates["sales_date"].dt.year
    dim_dates["month"] = dim_dates["sales_date"].dt.month
    dim_dates["quarter"] = dim_dates["sales_date"].dt.quarter
    dim_dates["month_name"] = dim_dates["sales_date"].dt.month_name()
    dim_dates["day_of_week"] = dim_dates["sales_date"].dt.day_name()
    dim_dates["year_month"] = dim_dates["sales_date"].dt.strftime("%Y-%m")

    fact_sales = cleaned[[
        "sale_id", "book_id", "date_id", "book_price", "quantity_sold", "unit_cost",
        "total_sales", "total_cost", "profit", "profit_margin_pct", "currency_code"
    ]].sort_values("sale_id").reset_index(drop=True)

    # Explicit Pandas joins and integrity checks: one fact -> one book and date.
    enriched = fact_sales.merge(dim_books, on="book_id", how="left", validate="many_to_one", indicator=True)
    assert (enriched["_merge"] == "both").all(), "Unmatched book dimension rows"
    enriched = enriched.drop(columns="_merge")
    enriched = enriched.merge(dim_dates, on="date_id", how="left", validate="many_to_one", indicator=True)
    assert (enriched["_merge"] == "both").all(), "Unmatched date dimension rows"
    enriched = enriched.drop(columns="_merge")
    assert len(enriched) == len(fact_sales), "Join unexpectedly changed the number of sales"
    return dim_books, dim_dates, fact_sales, enriched


def run_files_ingestion_pipeline(file_path: str | Path, output_dir: str | Path | None = None) -> dict:
    """Execute ingestion, cleaning, dimension/fact generation, joins and validation."""
    source = Path(file_path).expanduser().resolve()
    output = Path(output_dir).expanduser().resolve() if output_dir else source.parent / "etl_output"
    output.mkdir(parents=True, exist_ok=True)

    print("=" * 70)
    print("DEPI PROJECT - DATA ENGINEERING: FILES INGESTION + PANDAS ETL")
    print("=" * 70)
    print("[1/5] Ingest and validate columns")
    raw = load_source(source)
    raw.to_csv(output / "ingested_books_raw.csv", index=False, encoding="utf-8-sig")

    print("[2/5] Clean missing values, duplicates, types and formats")
    cleaned, rejected, metrics = clean_source(raw)
    print(f"      Input: {len(raw):,}; Cleaned: {len(cleaned):,}; Rejected: {len(rejected):,}")
    print(f"      Duplicate transactions removed: {metrics['exact_duplicate_transactions_removed']}")

    print("[3/5] Transform and build book/date dimensions and sales fact")
    books, dates, sales, enriched = build_star_schema(cleaned)
    if len(cleaned) != len(sales):
        raise AssertionError("Fact table does not match cleaned records")

    print("[4/5] Export clean data, star schema, joined result and rejected rows")
    cleaned_export = cleaned.drop(columns=["book_name_key", "source_row_number"]).copy()
    cleaned_export = cleaned_export.sort_values("sale_id")
    exports = {
        "books_sales_cleaned.csv": cleaned_export,
        "dim_books.csv": books,
        "dim_dates.csv": dates,
        "fact_sales.csv": sales,
        "books_sales_enriched.csv": enriched,
        "rejected_rows.csv": rejected,
    }
    for filename, frame in exports.items():
        frame.to_csv(output / filename, index=False, encoding="utf-8-sig", date_format="%Y-%m-%d")

    print("[5/5] Validate joins and generate the quality report")
    metrics.update({
        "distinct_books": int(len(books)),
        "distinct_sales_dates": int(len(dates)),
        "fact_sales_rows": int(len(sales)),
        "enriched_joined_rows": int(len(enriched)),
        "book_join_unmatched": 0,
        "date_join_unmatched": 0,
        "total_quantity_sold": int(sales["quantity_sold"].sum()),
        "total_sales_gbp": round(float(sales["total_sales"].sum()), 2),
        "total_cost_gbp": round(float(sales["total_cost"].sum()), 2),
        "total_profit_gbp": round(float(sales["profit"].sum()), 2),
        "output_files": sorted(["ingested_books_raw.csv", *exports.keys(), "etl_quality_report.json"]),
        "notes": [
            "The source file is preserved unchanged.",
            "Missing or invalid required identity/financial fields are quarantined into rejected_rows.csv.",
            "Missing book type/availability becomes Unknown; unrecognized ratings remain nullable.",
            "Repeated titles on different sales dates are NOT removed as duplicates.",
            "Sale IDs are synthetic row identifiers; no original transaction IDs exist in the source.",
            "All monetary values are in GBP; book_price is converted from £ text to float.",
            "Book prices may vary over time; prices therefore remain in fact_sales.",
        ],
    })
    (output / "etl_quality_report.json").write_text(
        json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(f"      Books: {len(books):,}; Dates: {len(dates):,}; Joined sales: {len(enriched):,}")
    print(f"      All output files: {output}")
    print("ETL COMPLETED SUCCESSFULLY")
    return metrics


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="DEPI Books Ingestion + ETL using Pandas")
    parser.add_argument("--input", default=str(Path(__file__).resolve().parent / "books_data_with_sales.csv"))
    parser.add_argument("--output", default=None, help="Optional destination directory")
    args = parser.parse_args()
    run_files_ingestion_pipeline(args.input, args.output)
