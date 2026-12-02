from datetime import datetime, timedelta
from pathlib import Path
from airflow.providers.standard.operators.bash import BashOperator
import pandas as pd
import json
import sys


# =====================================================
# Project Paths
# =====================================================

PROJECT_PATH = Path(r"C:\AirFlow\DEPI_PROJECT")
DOCKER_PROJECT_PATH = Path("/opt/airflow/DEPI_PROJECT")

if PROJECT_PATH.exists():
    sys.path.insert(0, str(PROJECT_PATH))
else:
    sys.path.insert(0, str(DOCKER_PROJECT_PATH))


# =====================================================
# Airflow Imports
# =====================================================

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator


# =====================================================
# ETL Modules
# =====================================================

from ingestion_pipeline import (
    load_source,
    clean_source,
    build_star_schema
)

from etl_modules.quality_checks import (
    export_outputs,
    generate_quality_report
)


# =====================================================
# Paths
# =====================================================

BASE_DIR = Path("/opt/airflow/DEPI_PROJECT")

SCRAPED_FILE = BASE_DIR / "data" / "raw" / "books_data_new.csv"

# Scraped books + simulated sales columns (the original
# books_data_with_sales.csv is left untouched).
SOURCE_FILE = BASE_DIR / "data" / "raw" / "books_scraped_with_sales.csv"

# Simulated-sales settings (the website has no sales data)
SALES_SEED = 42
# Ranges calibrated on the original books_data_with_sales.csv
SALES_START_DATE = "2025-01-01"
SALES_END_DATE = "2026-11-30"
SALES_MAX_QUANTITY = 20
UNIT_COST_RATIO = (0.55, 0.78)   # unit cost as a share of book price

STAGING_DIR = BASE_DIR / "data" / "validated"

OUTPUT_DIR = BASE_DIR / "data" / "processed"


# =====================================================
# Task 0: Generate Sales (simulated, reproducible)
# =====================================================

def generate_sales_task():
    """Add simulated sales columns to the scraped books.

    books.toscrape.com has no sales data, so one sale per scraped book is
    simulated with a fixed seed (same input -> same output on every run).
    """
    import numpy as np

    books = pd.read_csv(
        SCRAPED_FILE,
        encoding="utf-8-sig",
        dtype="string"
    )

    rng = np.random.default_rng(SALES_SEED)
    n = len(books)

    price = pd.to_numeric(
        books["book_price"].str.replace("£", "", regex=False)
                           .str.replace(",", "", regex=False),
        errors="coerce"
    )

    all_days = pd.date_range(SALES_START_DATE, SALES_END_DATE, freq="D")
    sales_date = all_days[rng.integers(0, len(all_days), size=n)]
    quantity = rng.integers(1, SALES_MAX_QUANTITY + 1, size=n)
    unit_cost = (price * rng.uniform(*UNIT_COST_RATIO, size=n)).round(2)

    total_sales = (price * quantity).round(2)
    total_cost = (unit_cost * quantity).round(2)
    profit = (total_sales - total_cost).round(2)
    margin = (profit / total_sales.where(total_sales.ne(0)) * 100).round(2)

    books["sales_date"] = sales_date.strftime("%Y-%m-%d")
    books["quantity_sold"] = quantity
    books["unit_cost"] = unit_cost
    books["total_sales"] = total_sales
    books["total_cost"] = total_cost
    books["profit"] = profit
    books["profit_margin_pct"] = margin

    SOURCE_FILE.parent.mkdir(parents=True, exist_ok=True)
    books.to_csv(SOURCE_FILE, index=False, encoding="utf-8-sig")

    print(f"Generate sales completed: {len(books)} rows -> {SOURCE_FILE}")


# =====================================================
# Task 1: Ingestion
# =====================================================

def ingestion_task():

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    STAGING_DIR.mkdir(parents=True, exist_ok=True)

    raw = load_source(SOURCE_FILE)

    raw.to_csv(
        STAGING_DIR / "ingested_books_raw.csv",
        index=False,
        encoding="utf-8-sig"
    )

    print(f"Ingestion completed: {len(raw)} rows")


# =====================================================
# Task 2: Cleaning
# =====================================================

def cleaning_task():

    raw = load_source(
        STAGING_DIR / "ingested_books_raw.csv"
    )

    cleaned, rejected, metrics = clean_source(raw)

    cleaned.to_csv(
        STAGING_DIR / "cleaned.csv",
        index=False,
        encoding="utf-8-sig"
    )

    rejected.to_csv(
        STAGING_DIR / "rejected.csv",
        index=False,
        encoding="utf-8-sig"
    )

    with open(
        STAGING_DIR / "cleaning_metrics.json",
        "w",
        encoding="utf-8"
    ) as file:

        json.dump(
            metrics,
            file,
            ensure_ascii=False,
            indent=2
        )

    print(
        f"Cleaning completed: "
        f"{len(cleaned)} cleaned, "
        f"{len(rejected)} rejected"
    )


# =====================================================
# Task 3: Transformation
# =====================================================

def transformation_task():

    cleaned = pd.read_csv(
        STAGING_DIR / "cleaned.csv",
        encoding="utf-8-sig",
        parse_dates=["sales_date"]
    )

    books, dates, sales, enriched = build_star_schema(cleaned)

    outputs = {
        "dim_books.csv": books,
        "dim_dates.csv": dates,
        "fact_sales.csv": sales,
        "books_sales_enriched.csv": enriched
    }

    for filename, frame in outputs.items():

        frame.to_csv(
            STAGING_DIR / filename,
            index=False,
            encoding="utf-8-sig",
            date_format="%Y-%m-%d"
        )

    print("Transformation completed successfully")


# =====================================================
# Task 4: Export
# =====================================================

def export_task():

    cleaned = pd.read_csv(
        STAGING_DIR / "cleaned.csv",
        encoding="utf-8-sig",
        parse_dates=["sales_date"]
    )

    rejected = pd.read_csv(
        STAGING_DIR / "rejected.csv",
        encoding="utf-8-sig"
    )

    books = pd.read_csv(
        STAGING_DIR / "dim_books.csv",
        encoding="utf-8-sig"
    )

    dates = pd.read_csv(
        STAGING_DIR / "dim_dates.csv",
        encoding="utf-8-sig",
        parse_dates=["sales_date"]
    )

    sales = pd.read_csv(
        STAGING_DIR / "fact_sales.csv",
        encoding="utf-8-sig"
    )

    enriched = pd.read_csv(
        STAGING_DIR / "books_sales_enriched.csv",
        encoding="utf-8-sig",
        parse_dates=["sales_date"]
    )

    export_outputs(
        cleaned,
        rejected,
        books,
        dates,
        sales,
        enriched,
        OUTPUT_DIR
    )

    print("Export completed successfully")


# =====================================================
# Task 5: Quality Report
# =====================================================

def quality_report_task():

    books = pd.read_csv(
        STAGING_DIR / "dim_books.csv",
        encoding="utf-8-sig"
    )

    dates = pd.read_csv(
        STAGING_DIR / "dim_dates.csv",
        encoding="utf-8-sig",
        parse_dates=["sales_date"]
    )

    sales = pd.read_csv(
        STAGING_DIR / "fact_sales.csv",
        encoding="utf-8-sig"
    )

    enriched = pd.read_csv(
        STAGING_DIR / "books_sales_enriched.csv",
        encoding="utf-8-sig",
        parse_dates=["sales_date"]
    )

    with open(
        STAGING_DIR / "cleaning_metrics.json",
        "r",
        encoding="utf-8"
    ) as file:

        metrics = json.load(file)

    generate_quality_report(
        books,
        dates,
        sales,
        enriched,
        metrics,
        OUTPUT_DIR
    )

    print("Quality report generated successfully")


# =====================================================
# DAG Definition
# =====================================================

with DAG(
    dag_id="books_etl_pipeline",

    start_date=datetime(2026, 11, 16),

    schedule=None,

    catchup=False,

    tags=["DEPI", "ETL", "Books"],

) as dag:

    scraping = BashOperator(
        task_id="scraping",
        bash_command="python /opt/airflow/DEPI_PROJECT/scraping/books_scraper.py",
        retries=2,
        retry_delay=timedelta(minutes=2),
        execution_timeout=timedelta(minutes=30),
    )

    generate_sales = PythonOperator(
        task_id="generate_sales",
        python_callable=generate_sales_task
    )

    ingestion = PythonOperator(
        task_id="ingestion",
        python_callable=ingestion_task
    )

    cleaning = PythonOperator(
        task_id="cleaning",
        python_callable=cleaning_task
    )

    transformation = PythonOperator(
        task_id="transformation",
        python_callable=transformation_task
    )

    export = PythonOperator(
        task_id="export",
        python_callable=export_task
    )

    quality_report = PythonOperator(
        task_id="quality_report",
        python_callable=quality_report_task
    )
    load_dim_books = BashOperator(
    task_id="load_dim_books",
    bash_command="python /opt/airflow/DEPI_PROJECT/loading/load_dim_books.py"
    )

    load_dim_dates = BashOperator(
    task_id="load_dim_dates",
    bash_command="python /opt/airflow/DEPI_PROJECT/loading/load_dim_dates.py"
    )

    load_fact_sales = BashOperator(
    task_id="load_fact_sales",
    bash_command="python /opt/airflow/DEPI_PROJECT/loading/load_fact_sales.py"
    )

    scraping >> generate_sales >> ingestion >> cleaning >> transformation >> export

    export >> [load_dim_books, load_dim_dates]

    [load_dim_books, load_dim_dates] >> load_fact_sales

    load_fact_sales >> quality_report
