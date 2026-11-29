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

SOURCE_FILE = BASE_DIR / "data" / "raw" / "books_data_with_sales.csv"

STAGING_DIR = BASE_DIR / "data" / "validated"

OUTPUT_DIR = BASE_DIR / "data" / "processed"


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

    scraping >> ingestion >> cleaning >> transformation >> export

    export >> [load_dim_books, load_dim_dates]

    [load_dim_books, load_dim_dates] >> load_fact_sales

    load_fact_sales >> quality_report