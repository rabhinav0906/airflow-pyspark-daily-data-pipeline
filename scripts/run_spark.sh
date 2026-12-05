#!/bin/bash

# Get project directory
PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"

# Accept batch date
BATCH_DATE=$1

# Check batch date
if [ -z "$BATCH_DATE" ]; then
    echo "Error: Batch date is required."
    echo "Usage: ./run_spark.sh YYYY-MM-DD"
    exit 1
fi

# Run PySpark job
spark-submit \
    --master local[2] \
    "$PROJECT_DIR/pyspark/process_data.py" \
    --batch-date "$BATCH_DATE" \
    --hold-seconds 60