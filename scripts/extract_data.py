import psycopg2
import pandas as pd

from pathlib import Path
from datetime import date
import argparse


# Project directory
BASE_DIR = Path(__file__).resolve().parent.parent


def extract_data(batch_date):

    if isinstance(batch_date, str):
        batch_date = date.fromisoformat(batch_date)

    # Create date-based input folder
    output_dir = BASE_DIR / "data" / "input" / str(batch_date)
    output_dir.mkdir(parents=True, exist_ok=True)

    # Connect to PostgreSQL
    conn = psycopg2.connect(
        host="localhost",
        port=5435,
        database="pipeline_db",
        user="pipeline_user",
        password="123456"
    )

    try:
        tables = {
            "customers": "SELECT * FROM customers",
            "products": "SELECT * FROM products",
            "transactions": """
                SELECT *
                FROM transactions
                WHERE transaction_date = %s
            """
        }

        for table_name, query in tables.items():

            cursor = conn.cursor()

            if table_name == "transactions":
                cursor.execute(query, (batch_date,))
            else:
                cursor.execute(query)

            rows = cursor.fetchall()

            columns = [
                description[0]
                for description in cursor.description
            ]

            df = pd.DataFrame(rows, columns=columns)

            # Save as Parquet
            file_path = output_dir / f"{table_name}.parquet"

            df.to_parquet(
                file_path,
                index=False,
                engine="pyarrow"
            )

            print(f"{table_name}: {len(df)} records exported.")

            cursor.close()

        print(f"Data extraction completed for {batch_date}.")

    finally:
        conn.close()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch-date",
        default=str(date.today()),
        help="Batch date in YYYY-MM-DD format"
    )

    args = parser.parse_args()

    extract_data(args.batch_date)