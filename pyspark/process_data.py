import argparse
import time
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum, countDistinct


BASE_DIR = Path(__file__).resolve().parent.parent


def process_data(batch_date, hold_seconds=0):

    input_dir = BASE_DIR / "data" / "input" / batch_date
    output_dir = BASE_DIR / "data" / "output" / batch_date

    # Create Spark session
    spark = (
        SparkSession.builder
        .appName("DailyDataPipeline")
        .getOrCreate()
    )

    try:
        # Hold Spark job for process inspection
        if hold_seconds > 0:
            print(f"Holding Spark job for {hold_seconds} seconds...")
            time.sleep(hold_seconds)

        # Read Parquet files
        customers_df = spark.read.parquet(
            str(input_dir / "customers.parquet")
        )

        products_df = spark.read.parquet(
            str(input_dir / "products.parquet")
        )

        transactions_df = spark.read.parquet(
            str(input_dir / "transactions.parquet")
        )

        # Join transactions with customers
        customer_data = transactions_df.join(
            customers_df,
            on="customer_id",
            how="inner"
        )

        # Join with products
        joined_df = customer_data.join(
            products_df,
            on="product_id",
            how="inner"
        )

        # Calculate revenue
        joined_df = joined_df.withColumn(
            "revenue",
            col("quantity") * col("price")
        )

        # Aggregate data by city and category
        result_df = joined_df.groupBy(
            "city",
            "category"
        ).agg(
            countDistinct("transaction_id").alias("total_transactions"),
            sum("quantity").alias("total_quantity"),
            sum("revenue").alias("total_revenue")
        )

        # Display result
        result_df.show(truncate=False)

        # Save output as Parquet
        result_df.write \
            .mode("overwrite") \
            .parquet(str(output_dir))

        print(f"Processing completed for {batch_date}")

    finally:
        spark.stop()


if __name__ == "__main__":

    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--batch-date",
        required=True,
        help="Batch date in YYYY-MM-DD format"
    )

    parser.add_argument(
        "--hold-seconds",
        type=int,
        default=0,
        help="Keep the Spark job alive for the given seconds"
    )

    args = parser.parse_args()

    process_data(args.batch_date, args.hold_seconds)