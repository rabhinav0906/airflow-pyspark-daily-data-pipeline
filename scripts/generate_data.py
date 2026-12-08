import psycopg2
import random
import argparse
from datetime import date


def generate_data(batch_date=None):

    if batch_date is None:
        batch_date = date.today()
    elif isinstance(batch_date, str):
        batch_date = date.fromisoformat(batch_date)

    # Connect to PostgreSQL
    conn = psycopg2.connect(
        host="localhost",
        port=5435,
        database="pipeline_db",
        user="pipeline_user",
        password="123456"
    )

    cursor = conn.cursor()

    try:
        # Generate 2000 customers only if table is empty
        cursor.execute("SELECT COUNT(*) FROM customers")
        customer_count = cursor.fetchone()[0]

        if customer_count == 0:
            random.seed(100)

            cities = [
                "Delhi", "Mumbai", "Noida", "Ghaziabad",
                "Pune", "Bangalore", "Jaipur", "Lucknow"
            ]

            customers = [
                (f"Customer_{i}", random.choice(cities))
                for i in range(1, 2001)
            ]

            cursor.executemany(
                """
                INSERT INTO customers (customer_name, city)
                VALUES (%s, %s)
                """,
                customers
            )

            print("2000 customers created.")

        # Generate 200 products only if table is empty
        cursor.execute("SELECT COUNT(*) FROM products")
        product_count = cursor.fetchone()[0]

        if product_count == 0:
            random.seed(200)

            product_names = [
                "Laptop", "Mobile", "Keyboard", "Mouse",
                "Monitor", "Headphones", "Tablet", "Charger",
                "Speaker", "Smartwatch", "Printer", "Camera",
                "Router", "USB Drive", "Power Bank",
                "Webcam", "SSD", "Hard Drive", "Microphone",
                "Projector"
            ]

            categories = [
                "Electronics", "Accessories", "Computer"
            ]

            products = [
                (
                    f"{random.choice(product_names)}_{i}",
                    random.choice(categories),
                    round(random.uniform(500, 80000), 2)
                )
                for i in range(1, 201)
            ]

            cursor.executemany(
                """
                INSERT INTO products (product_name, category, price)
                VALUES (%s, %s, %s)
                """,
                products
            )

            print("200 products created.")

        # Check whether transactions already exist for this date
        cursor.execute(
            """
            SELECT COUNT(*)
            FROM transactions
            WHERE transaction_date = %s
            """,
            (batch_date,)
        )

        existing_count = cursor.fetchone()[0]

        if existing_count > 0:
            print(f"Transactions already exist for {batch_date}. Skipping.")
        else:
            cursor.execute("SELECT customer_id FROM customers")
            customer_ids = [row[0] for row in cursor.fetchall()]

            cursor.execute("SELECT product_id FROM products")
            product_ids = [row[0] for row in cursor.fetchall()]

            if not customer_ids or not product_ids:
                raise ValueError("Customers or products table is empty.")

            # Generate exactly 1000 transactions for this date
            rng = random.Random(batch_date.toordinal())
            transaction_count = 1000

            transactions = [
                (
                    rng.choice(customer_ids),
                    rng.choice(product_ids),
                    rng.randint(1, 5),
                    batch_date
                )
                for _ in range(transaction_count)
            ]

            cursor.executemany(
                """
                INSERT INTO transactions
                (customer_id, product_id, quantity, transaction_date)
                VALUES (%s, %s, %s, %s)
                """,
                transactions
            )

            print(
                f"{transaction_count} transactions created for {batch_date}."
            )

        conn.commit()
        print("Data generation completed successfully.")

    except Exception:
        conn.rollback()
        raise

    finally:
        cursor.close()
        conn.close()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch-date",
        default=None,
        help="Batch date in YYYY-MM-DD format"
    )

    args = parser.parse_args()

    generate_data(args.batch_date)