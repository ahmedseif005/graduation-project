# Import Python Libraries
import pandas as pd
import pymssql


# SQL Server connection settings
DB_HOST = "host.docker.internal"
DB_PORT = 1433
DB_USER = "sa"
DB_PASSWORD = "Sa@12345"

TARGET_DB = "BooksSalesDWH"

SOURCE_FILE = "/opt/airflow/DEPI_PROJECT/data/processed/dim_books.csv"


# ---- Step 1: Read books from CSV -----------------------------------------

books_df = pd.read_csv(
    SOURCE_FILE,
    encoding="utf-8-sig"
)

books = books_df[
    [
        "book_id",
        "book_name",
        "book_type",
        "availability",
        "rating"
    ]
].values.tolist()

print(f"{len(books)} books have been read from CSV.")


# ---- Step 2: Connect to SQL Server ---------------------------------------

target_conn = pymssql.connect(
    server=DB_HOST,
    port=DB_PORT,
    user=DB_USER,
    password=DB_PASSWORD,
    database=TARGET_DB
)

target_cursor = target_conn.cursor()


# ---- Step 3: Insert books into the data warehouse ------------------------

try:

    for book in books:

        target_cursor.execute(
            """
            INSERT INTO dbo.dim_books
            (
                book_id,
                book_name,
                book_type,
                availability,
                rating
            )
            VALUES (%s, %s, %s, %s, %s)
            """,
            tuple(
                None if pd.isna(value) else value
                for value in book
            )
        )

    target_conn.commit()

    print(
        f"{len(books)} books have been inserted "
        f"into {TARGET_DB}.dbo.dim_books."
    )

except Exception:

    target_conn.rollback()
    raise

finally:

    target_cursor.close()
    target_conn.close()