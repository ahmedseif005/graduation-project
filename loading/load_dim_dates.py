import pandas as pd
import pymssql

DB_HOST = "host.docker.internal"
DB_PORT = 1433
DB_USER = "sa"
DB_PASSWORD = "Sa@12345"

TARGET_DB = "BooksSalesDWH"
SOURCE_FILE = "/opt/airflow/DEPI_PROJECT/data/processed/dim_dates.csv"

# ---- Step 1: Read dates from CSV -----------------------------------------


dates_df = pd.read_csv(
    SOURCE_FILE,
    encoding= "UTF-8-sig",
    parse_dates=["sales_date"]
)

dates = dates_df[
    [
        "date_id",
        "sales_date",
        "year",
        "month",
        "quarter",
        "month_name",
        "day_of_week",
        "year_month"
    ]
].values.tolist()

print(f"{len(dates)} dates have been read from CSV.")

# ---- Step 2: Connect to SQL Server ---------------------------------------

target_conn = pymssql.connect(
    server = DB_HOST,
    port = DB_PORT,
    user = DB_USER,
    password = DB_PASSWORD,
    database = TARGET_DB 
)

target_cursor = target_conn.cursor()

# ---- Step 3: Insert dates into the data warehouse ------------------------

try:

    for date in dates:

        target_cursor.execute(
            """
            INSERT INTO dbo.dim_dates
            (
             date_id,
             sales_date,
             year,
             month,
             quarter,
             month_name, 
             day_of_week,
             year_month
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            tuple(
                None if pd.isna(value) else value
                for value in date
            )
        )

    target_conn.commit()

    print(
        f"{len(dates)} dates have been inserted "
        f"into {TARGET_DB}.dbo.dim_dates."
    )

except Exception:

    target_conn.rollback()
    raise

finally:

    target_cursor.close()
    target_conn.close()
