import pandas as pd
import os
from pathlib import Path
from pandas.api.types import (
    is_numeric_dtype,
    is_string_dtype
)


def run_files_ingestion_pipeline(file_path):

    print("=" * 60)
    print("DEPI PROJECT - DATA ENGINEERING TRACK")
    print("MODULE: FILES INGESTION")
    print("ENGINEER: SARAH ASHRAF MEGAHED")
    print("=" * 60)

    if not os.path.exists(file_path):
        print("ERROR: File not found:", file_path)
        return None

    print("\\n[STEP 1] Loading Raw Data...")

    try:
        extension = Path(file_path).suffix.lower()

        if extension in [".xlsx", ".xls"]:
            df_raw = pd.read_excel(file_path)

        elif extension == ".csv":
            df_raw = pd.read_csv(file_path)

        elif extension == ".json":
            df_raw = pd.read_json(file_path)

        else:
            print("ERROR: Unsupported file format.")
            return None

        print("File loaded successfully!")
        print("Total Records:", len(df_raw))
        print("Total Columns:", len(df_raw.columns))

    except Exception as e:
        print("ERROR Loading File:", e)
        return None

    print("\\n[STEP 2] Schema Validation...")

    # Updated schema based on books_data_with_sales.csv
    expected_schema = {
        "book_name": "text",
        "book_price": "currency",
        "availability": "text",
        "rating": "text",
        "book_type": "text",
        "sales_date": "date",
        "quantity_sold": "numeric",
        "unit_cost": "numeric",
        "total_sales": "numeric",
        "total_cost": "numeric",
        "profit": "numeric",
        "profit_margin_pct": "numeric"
    }

    required_columns = set(expected_schema.keys())
    actual_columns = set(df_raw.columns)

    missing_columns = required_columns - actual_columns

    if missing_columns:
        print("SCHEMA VALIDATION FAILED!")
        print("Missing Columns:", missing_columns)
        return None

    print("All required columns are present.")

    print("\\n[STEP 3] Data Type Validation...")

    type_errors = []

    for col, expected_type in expected_schema.items():

        actual_type = df_raw[col].dtype

        if expected_type == "numeric":
            valid_type = is_numeric_dtype(df_raw[col])

        elif expected_type == "text":
            valid_type = is_string_dtype(df_raw[col])

        elif expected_type == "currency":
            # book_price contains values such as £51.77 in the source CSV.
            converted_price = pd.to_numeric(
                df_raw[col].astype(str).str.replace("£", "", regex=False).str.strip(),
                errors="coerce"
            )
            valid_type = converted_price.notna().all()

        elif expected_type == "date":
            converted_date = pd.to_datetime(df_raw[col], errors="coerce")
            valid_type = converted_date.notna().all()

        else:
            valid_type = False

        if valid_type:
            print(f"{col}: {actual_type} - OK")
        else:
            print(f"{col}: {actual_type} - INVALID")
            type_errors.append(col)

    if type_errors:
        print("DATA TYPE VALIDATION FAILED:", type_errors)
        return None

    print("Data Type Validation Passed!")

    print("\\n[STEP 4] Data Quality Inspection...")

    print("\\nMissing Values:")
    print(df_raw.isnull().sum())

    duplicate_count = df_raw.duplicated().sum()

    print("\\nDuplicate Records:", duplicate_count)

    print("\\nTotal Rows:", len(df_raw))
    print("Total Columns:", len(df_raw.columns))

    print("\\n[STEP 5] Raw Data Preview:")

    print(df_raw.head().to_string(index=False))

    print("\\n[STEP 6] Exporting Raw Data...")

    output_path = (
        Path(file_path).parent / "ingested_books_raw.csv"
    )

    try:
        df_raw.to_csv(
            output_path,
            index=False,
            encoding="utf-8-sig"
        )

        print("Raw Data Exported Successfully!")
        print("Output File:", output_path)

    except Exception as e:
        print("ERROR Exporting File:", e)
        return None

    print("\\n" + "=" * 60)
    print("FILES INGESTION COMPLETED SUCCESSFULLY!")
    print("Ready for ETL Developer.")
    print("=" * 60)

    return df_raw


if __name__ == "__main__":

    project_folder = Path(__file__).resolve().parent

    # Keep books_data_with_sales.csv in the same folder as this Python file.
    file_path = project_folder / "books_data_with_sales.csv"

    run_files_ingestion_pipeline(file_path)
