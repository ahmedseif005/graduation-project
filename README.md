# Books Sales ETL — DEPI Data Engineering Project

An Airflow-orchestrated Pandas pipeline for the DEPI Data Engineering brief *E-Commerce Data Integration & Analytics Pipeline*. The dataset is a books catalogue scraped from books.toscrape.com, so the "products" are books: the source has no customers, no orders and no transactions.

**The sales figures in this repository are simulated.** Read [Simulated sales](#simulated-sales) before quoting any number from `etl_output/`.

## Pipeline

The DAG `books_etl_pipeline` (`books_etl_pipeline.py`) runs nine tasks:

| # | Task | What it does | Output |
|---|---|---|---|
| 1 | `scraping` | Scrapes 500 books: title, price, stock, rating, category | `data/raw/books_data_new.csv` |
| 2 | `generate_sales` | Adds the simulated sales columns with a fixed seed | `data/raw/books_scraped_with_sales.csv` |
| 3 | `ingestion` | Reads the file, checks the 12 required columns, snapshots the raw input | `data/validated/ingested_books_raw.csv` |
| 4 | `cleaning` | Types, missing values, duplicates, rejected rows, recomputed totals | `cleaned.csv`, `rejected.csv`, `cleaning_metrics.json` |
| 5 | `transformation` | Splits the cleaned data into dimensions and fact, then joins them back | four CSVs in `data/validated/` |
| 6 | `export` | Writes the processed outputs | `data/processed/` |
| 7 | `load_dim_books`, `load_dim_dates` | Loads the dimensions into SQL Server | `BooksSalesDWH` |
| 8 | `load_fact_sales` | Loads the fact table after both dimensions | `BooksSalesDWH` |
| 9 | `quality_report` | Writes the data-quality report | `data/processed/` |

Only the `scraping` task has retries (2 retries, 2-minute delay, 30-minute timeout). The DAG is not scheduled (`schedule=None`), so it runs only when triggered by hand.

Tasks 1 and 7–8 call modules that are not in this repository yet. [MISSING.md](MISSING.md) lists each import and what it has to provide.

## Simulated sales

books.toscrape.com publishes no sales data. `generate_sales_task()` in `books_etl_pipeline.py` adds one simulated sale per book:

- sale date: a random day between 2025-01-01 and 2026-11-30
- quantity sold: an integer from 1 to 20
- unit cost: 55% to 78% of the list price
- `total_sales`, `total_cost`, `profit` and `profit_margin_pct`: computed from the three values above

Everything is drawn from `numpy.random.default_rng(42)`, so the same input produces the same output on every run. It is reproducible, and it is still synthetic: one sale per book, no repeat purchases, and no customer behind any row. Every revenue, cost and margin figure in `etl_output/` and `data/processed/` is generated the same way.

`books_data_with_sales.csv` is sample input in that shape: its 500 rows have quantities from 1 to 20, unit costs between 0.55 and 0.78 of the list price, and sale dates from 2025-01-04 to 2026-11-13, which are exactly the generator's ranges. Treat it as sample data, not as real transactions.

## Cleaning and validation rules

Implemented in `ingestion_pipeline.py`:

- Empty strings, `N/A`, `null`, `None`, `nan` and `?` are treated as missing.
- A missing book type or stock status becomes `Unknown`. A missing rating stays null rather than being invented.
- `unit_cost` is recovered from `total_cost / quantity_sold` when the quantity is known and greater than zero.
- `book_price` is converted from `£51.77` text to a number; ratings are converted from words (`One` to `Five`) to 1–5; `sales_date` is parsed as ISO 8601 into a datetime.
- Duplicates are removed on the full transaction key (title, price, stock, rating, type, date, quantity, unit cost). The same title sold on two dates is two transactions, not a duplicate.
- `total_sales`, `total_cost`, `profit` and `profit_margin_pct` are recalculated from price, quantity and unit cost, and the report counts how many source values disagreed.
- A row is rejected into `rejected_rows.csv` with a reason when the title, the sale date, the price, the quantity or the unit cost is missing or invalid.

Not checked: out-of-range ratings are set to null instead of rejected, and there is no future-date check, no price-outlier check and no reconciliation between source and warehouse row counts.

## Star schema

| Table | Key | Columns |
|---|---|---|
| `dim_books` | `book_id` | `book_name`, `book_type`, `availability`, `rating` |
| `dim_dates` | `date_id` (`YYYYMMDD`) | `sales_date`, `year`, `month`, `quarter`, `month_name`, `day_of_week`, `year_month` |
| `fact_sales` | `sale_id` | `book_id`, `date_id`, `book_price`, `quantity_sold`, `unit_cost`, `total_sales`, `total_cost`, `profit`, `profit_margin_pct`, `currency_code` |

`dim_books` keeps the latest observed attributes per book, so a change to a book's rating or stock status overwrites the earlier value. `book_id` is derived from the position of the title in a sorted list, and `sale_id` is a row number, so both are regenerated on every run. There is no `dim_customer` yet.

## Repository layout

```
.
├── books_etl_pipeline.py         Airflow DAG: scrape → generate → ingest → clean → transform → export → load → report
├── ingestion_pipeline.py         Pandas ETL: load_source, clean_source, build_star_schema
├── depi_files_ingestion.py       Standalone ingestion and type-validation module (team file, not imported by the DAG)
├── depi.ipynb                    Scraping notebook: 500 books from books.toscrape.com
├── books_data_new.csv            Scraped catalogue, the pipeline input
├── books_data_with_sales.csv     Sample input with the simulated sales columns
├── etl_output/                   Output of the standalone ETL run
├── requirements.txt
├── README.md                     This file
├── README_AR.md                  Arabic walkthrough of the same ETL
├── MISSING.md                    Modules the DAG imports that are still missing
├── Architecture_diagram.pdf      Pipeline diagram
├── ملخص_العمل_ETL_بالعربي.docx     Arabic summary of the work
└── خطة وتوثيق مشروع هندسة البيانات.pdf   Arabic project plan, roles, risks and KPIs
```

## How to run

The Pandas ETL runs on its own:

```bash
pip install -r requirements.txt
python ingestion_pipeline.py
```

It reads `books_data_with_sales.csv` and rewrites everything in `etl_output/`. To use another file:

```bash
python ingestion_pipeline.py --input "C:/path/books.csv"
```

The Airflow DAG expects the project at `/opt/airflow/DEPI_PROJECT` inside the container, with `data/raw`, `data/validated` and `data/processed` below it. It cannot run until the modules in [MISSING.md](MISSING.md) are added.

## Outputs

| File | Contents |
|---|---|
| `etl_output/books_sales_cleaned.csv` | Cleaned transactions with IDs, date parts and currency |
| `etl_output/dim_books.csv` | One row per book |
| `etl_output/dim_dates.csv` | One row per sale date |
| `etl_output/fact_sales.csv` | Sales with foreign keys and measures |
| `etl_output/books_sales_enriched.csv` | Fact joined to both dimensions |
| `etl_output/rejected_rows.csv` | Rejected rows with the reason (empty on the sample data) |
| `etl_output/ingested_books_raw.csv` | Snapshot of the input before cleaning |
| `etl_output/etl_quality_report.json` | Row counts, missing values, dtypes, join results |

A run on the sample data: 500 input rows, 0 missing values, 0 duplicates, 0 rejected, 499 books, 356 sale dates, 500 fact rows, and every row matched to a book and a date.

## Data dictionary: fact_sales

| Column | Type | Meaning |
|---|---|---|
| `sale_id` | integer | Generated surrogate key, not a source transaction ID |
| `book_id` | text | Foreign key to `dim_books` |
| `date_id` | integer | Foreign key to `dim_dates`, format `YYYYMMDD` |
| `book_price` | decimal | List price in GBP at the time of the sale |
| `quantity_sold` | integer | Units sold |
| `unit_cost` | decimal | Cost per unit in GBP |
| `total_sales` | decimal | `book_price × quantity_sold` |
| `total_cost` | decimal | `unit_cost × quantity_sold` |
| `profit` | decimal | `total_sales − total_cost` |
| `profit_margin_pct` | decimal | `profit ÷ total_sales × 100` |
| `currency_code` | text | `GBP` for every row |

## Known gaps

- No SQL schema, views, indexes or ERD, and no warehouse DDL in the repository.
- No `dim_customer`, and no customer or order data ingested from CSV or JSON.
- Loading is a full rewrite, not incremental or append.
- No screenshots of a successful DAG run.
- The DAG's scraping and loading modules are missing; see [MISSING.md](MISSING.md).

## Team

DEPI Data Engineering track, five members. Roles, responsibilities and the project plan are in the Arabic documentation PDF.
