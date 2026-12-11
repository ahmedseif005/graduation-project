# Modules the DAG still needs

`books_etl_pipeline.py` imports and runs files that exist in neither the project zip nor this repository. Until they are added, the DAG cannot be imported, so it cannot be scheduled or run. The Pandas ETL (`ingestion_pipeline.py`) runs on its own and is unaffected.

Each entry below is the exact line the DAG uses, followed by what that module has to provide. The requirements are read off the DAG's own calls, not from a design document.

## 1. Quality checks and export

```python
from etl_modules.quality_checks import (
    export_outputs,
    generate_quality_report
)
```

Needs `etl_modules/quality_checks.py` with two functions, called as:

```python
export_outputs(cleaned, rejected, books, dates, sales, enriched, OUTPUT_DIR)
generate_quality_report(books, dates, sales, enriched, metrics, OUTPUT_DIR)
```

`metrics` is the dictionary returned by `clean_source()`. `export_outputs` writes the processed files, and `generate_quality_report` writes the quality report, both into `data/processed/`.

## 2. Scraper task

```python
bash_command="python /opt/airflow/DEPI_PROJECT/scraping/books_scraper.py"
```

Needs `scraping/books_scraper.py`. It runs as a separate process, so it takes no arguments and must write its result to the path the next task reads:

```
/opt/airflow/DEPI_PROJECT/data/raw/books_data_new.csv
```

with the columns `book_name`, `book_price`, `availability`, `rating`, `book_type`. `depi.ipynb` in this repository is the working version of that scraper and can be turned into the module.

## 3. Warehouse loaders

```python
bash_command="python /opt/airflow/DEPI_PROJECT/loading/load_dim_books.py"
bash_command="python /opt/airflow/DEPI_PROJECT/loading/load_dim_dates.py"
bash_command="python /opt/airflow/DEPI_PROJECT/loading/load_fact_sales.py"
```

Needs `loading/load_dim_books.py`, `loading/load_dim_dates.py` and `loading/load_fact_sales.py`. Each runs as a separate process, reads its table from `data/processed/`, and loads it into SQL Server database `BooksSalesDWH`. `load_fact_sales` runs after both dimension loads, so it can rely on the dimension keys being present. `Architecture_diagram.pdf` names `pymssql` as the driver.

## 4. Also still missing

- `data/raw/books_scraped_with_sales.csv` is produced by `generate_sales`, so it does not need to be committed.
- The SQL side of the warehouse: table DDL, primary and foreign keys, the analytical views and the indexes. No `.sql` file exists anywhere in the project, and `BooksSalesDWH` has no schema in this repository.
- A `dim_customer` table and the customer/order source data the brief asks for.

## What is already fixed here

- The zip's `ingestion_pipeline_updated.py` is now `ingestion_pipeline.py`, which is the name the DAG imports.
- `books_etl_pipeline.py`, `etl_output/`, `requirements.txt`, `README_AR.md` and the Arabic summary are in place.
- `requirements.txt` now also lists what the DAG and the missing modules need, each under a comment saying which module it belongs to.
