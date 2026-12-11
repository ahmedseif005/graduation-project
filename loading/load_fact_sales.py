import pandas as pd
import pymssql

DB_HOST = "host.docker.internal"
DB_PORT = 1433
DB_USER = "sa"
DB_PASSWORD = "Sa@12345"

TARGET_DB = "BooksSalesDWH"
SOURCE_FILE = "/opt/airflow/DEPI_PROJECT/data/processed/fact_sales.csv"


# ---- Step 1: Read sales from CSV -----------------------------------------

sales_df = pd.read_csv(
    SOURCE_FILE,
    encoding="utf-8-sig"
)

# sale_id is excluded: it is an IDENTITY column in fact_sales,
# so SQL Server generates it automatically.
sales = sales_df[
    [
        "book_id",
        "date_id",
        "book_price",
        "quantity_sold",
        "unit_cost",
        "total_sales",
        "total_cost",
        "profit",
        "profit_margin_pct",
        "currency_code"
    ]
].values.tolist()

print(f"{len(sales)} sales have been read from CSV.")


# ---- Step 2: Connect to SQL Server ---------------------------------------

target_conn = pymssql.connect(
    server=DB_HOST,
    port=DB_PORT,
    user=DB_USER,
    password=DB_PASSWORD,
    database=TARGET_DB
)

target_cursor = target_conn.cursor()


# ---- Step 3: Insert sales into the data warehouse ------------------------

try:

    for sale in sales:

        target_cursor.execute(
            """
            INSERT INTO dbo.fact_sales
            (
                book_id,
                date_id,
                book_price,
                quantity_sold,
                unit_cost,
                total_sales,
                total_cost,
                profit,
                profit_margin_pct,
                currency_code
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """,
            tuple(
                None if pd.isna(value) else value
                for value in sale
            )
        )

    target_conn.commit()

    print(
        f"{len(sales)} sales have been inserted "
        f"into {TARGET_DB}.dbo.fact_sales."
    )

except Exception:

    target_conn.rollback()
    raise

finally:

    target_cursor.close()
    target_conn.close()
