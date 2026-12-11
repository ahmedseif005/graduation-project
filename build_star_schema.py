import sqlite3
from pathlib import Path
import pandas as pd


def find_etl_output_dir(start_dir: Path) -> Path:
    for candidate in [
        start_dir / "etl_output",
        start_dir / "DEPI_Books_ETL_Project" / "etl_output",
        start_dir / "DEPI_Books_ETL_Project" / "DEPI_Books_ETL_Project" / "etl_output",
    ]:
        if (candidate / "fact_sales.csv").exists():
            return candidate

    for csv_file in start_dir.rglob("fact_sales.csv"):
        if csv_file.parent.name == "etl_output":
            return csv_file.parent

    raise FileNotFoundError(
        f"Could not find etl_output/fact_sales.csv under: {start_dir}"
    )


def main() -> None:
    base_dir = Path(__file__).resolve().parent
    etl_dir = find_etl_output_dir(base_dir)

    db_path = base_dir / "depi_books_dw.db"
    sql_export_path = base_dir / "star_schema_and_views.sql"

    sql_script = """
PRAGMA foreign_keys = ON;

DROP VIEW IF EXISTS vw_monthly_performance;
DROP VIEW IF EXISTS vw_sales_by_category;
DROP VIEW IF EXISTS vw_sales_enriched;

DROP TABLE IF EXISTS fact_sales;
DROP TABLE IF EXISTS dim_dates;
DROP TABLE IF EXISTS dim_books;

-- 1. Dimension: Books
CREATE TABLE dim_books (
    book_id      TEXT PRIMARY KEY,
    book_name    TEXT NOT NULL,
    book_type    TEXT NOT NULL DEFAULT 'Unknown',
    availability TEXT NOT NULL DEFAULT 'Unknown',
    rating       INTEGER
);

-- 2. Dimension: Dates
CREATE TABLE dim_dates (
    date_id     INTEGER PRIMARY KEY,
    sales_date  TEXT NOT NULL,
    year        INTEGER NOT NULL,
    month       INTEGER NOT NULL,
    quarter     INTEGER NOT NULL,
    month_name  TEXT NOT NULL,
    day_of_week TEXT NOT NULL,
    year_month  TEXT NOT NULL
);

-- 3. Fact: Sales
CREATE TABLE fact_sales (
    sale_id           INTEGER PRIMARY KEY,
    book_id           TEXT NOT NULL,
    date_id           INTEGER NOT NULL,
    book_price        REAL NOT NULL,
    quantity_sold     INTEGER NOT NULL,
    unit_cost         REAL NOT NULL,
    total_sales       REAL NOT NULL,
    total_cost        REAL NOT NULL,
    profit            REAL NOT NULL,
    profit_margin_pct REAL NOT NULL,
    currency_code     TEXT NOT NULL DEFAULT 'GBP',
    FOREIGN KEY (book_id) REFERENCES dim_books(book_id),
    FOREIGN KEY (date_id) REFERENCES dim_dates(date_id)
);

CREATE INDEX idx_fact_sales_book_id ON fact_sales(book_id);
CREATE INDEX idx_fact_sales_date_id ON fact_sales(date_id);
CREATE INDEX idx_dim_dates_year_month ON dim_dates(year_month);

-- View 1: Enriched Sales
CREATE VIEW vw_sales_enriched AS
SELECT
    f.sale_id,
    f.book_id,
    b.book_name,
    b.book_type,
    b.availability,
    b.rating,
    f.date_id,
    d.sales_date,
    d.year,
    d.month,
    d.quarter,
    d.month_name,
    d.day_of_week,
    d.year_month,
    f.book_price,
    f.quantity_sold,
    f.unit_cost,
    f.total_sales,
    f.total_cost,
    f.profit,
    f.profit_margin_pct,
    f.currency_code
FROM fact_sales f
JOIN dim_books b ON f.book_id = b.book_id
JOIN dim_dates d ON f.date_id = d.date_id;

-- View 2: Sales & Profit by Book Category
CREATE VIEW vw_sales_by_category AS
SELECT
    b.book_type,
    COUNT(f.sale_id)             AS total_transactions,
    SUM(f.quantity_sold)         AS total_units_sold,
    ROUND(SUM(f.total_sales), 2) AS total_sales_gbp,
    ROUND(SUM(f.total_cost), 2)  AS total_cost_gbp,
    ROUND(SUM(f.profit), 2)      AS total_profit_gbp
FROM fact_sales f
JOIN dim_books b ON f.book_id = b.book_id
GROUP BY b.book_type;

-- View 3: Monthly Sales & Profit Trend
CREATE VIEW vw_monthly_performance AS
SELECT
    d.year,
    d.month,
    d.year_month,
    d.month_name,
    COUNT(f.sale_id)             AS transactions_count,
    SUM(f.quantity_sold)         AS units_sold,
    ROUND(SUM(f.total_sales), 2) AS sales_gbp,
    ROUND(SUM(f.total_cost), 2)  AS cost_gbp,
    ROUND(SUM(f.profit), 2)      AS profit_gbp
FROM fact_sales f
JOIN dim_dates d ON f.date_id = d.date_id
GROUP BY d.year, d.month, d.year_month, d.month_name
ORDER BY d.year, d.month;
""".strip() + "\n"

    sql_export_path.write_text(sql_script, encoding="utf-8")

    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(sql_script)

        df_books = pd.read_csv(etl_dir / "dim_books.csv")
        df_dates = pd.read_csv(etl_dir / "dim_dates.csv")
        df_sales = pd.read_csv(etl_dir / "fact_sales.csv")

        df_books.to_sql("dim_books", conn, if_exists="append", index=False)
        df_dates.to_sql("dim_dates", conn, if_exists="append", index=False)
        df_sales.to_sql("fact_sales", conn, if_exists="append", index=False)
        conn.commit()

        print("Rows in dim_books :", conn.execute("SELECT COUNT(*) FROM dim_books").fetchone()[0])
        print("Rows in dim_dates :", conn.execute("SELECT COUNT(*) FROM dim_dates").fetchone()[0])
        print("Rows in fact_sales:", conn.execute("SELECT COUNT(*) FROM fact_sales").fetchone()[0])

        print("\n--- Overall KPIs from vw_sales_enriched ---")
        kpis = pd.read_sql_query(
            """
            SELECT
                COUNT(*) AS rows_count,
                SUM(quantity_sold) AS total_units,
                ROUND(SUM(total_sales), 2) AS total_sales_gbp,
                ROUND(SUM(total_cost), 2) AS total_cost_gbp,
                ROUND(SUM(profit), 2) AS total_profit_gbp
            FROM vw_sales_enriched
            """,
            conn,
        )
        print(kpis.to_string(index=False))

        print("\n--- Top 5 Categories by Profit ---")
        top_cats = pd.read_sql_query(
            """
            SELECT * FROM vw_sales_by_category
            ORDER BY total_profit_gbp DESC
            LIMIT 5
            """,
            conn,
        )
        print(top_cats.to_string(index=False))
    finally:
        conn.close()

    print("\nDONE! Database:", db_path)
    print("DONE! SQL file:", sql_export_path)


if __name__ == "__main__":
    main()
    
