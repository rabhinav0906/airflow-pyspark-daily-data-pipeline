import sys
from pathlib import Path
from datetime import timedelta

import pendulum

from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.bash import BashOperator


# Project directory
PROJECT_DIR = Path(__file__).resolve().parents[2]

# Allow Airflow to import project scripts
sys.path.insert(0, str(PROJECT_DIR))

from scripts.generate_data import generate_data
from scripts.extract_data import extract_data


# Default task settings
default_args = {
    "owner": "airflow",
    "retries": 2,
    "retry_delay": timedelta(minutes=5)
}


# Get batch date once
def get_batch_date(**context):

    dag_run = context.get("dag_run")

    # Allow manual batch date during testing
    if dag_run and dag_run.conf:
        batch_date = dag_run.conf.get("batch_date")

        if batch_date:
            return batch_date

    # Use scheduled batch date
    return context["data_interval_start"].in_timezone(
        "Asia/Kolkata"
    ).strftime("%Y-%m-%d")


# Define DAG
with DAG(
    dag_id="daily_data_pipeline",
    default_args=default_args,
    description="Daily PostgreSQL to PySpark data pipeline",
    schedule="0 0 * * *",
    start_date=pendulum.datetime(
        2026, 12, 4, tz="Asia/Kolkata"
    ),
    catchup=False,
    max_active_runs=1,
    tags=["Python", "PySpark", "PostgreSQL"]
) as dag:

    # Task 1: Get batch date
    batch_date_task = PythonOperator(
        task_id="get_batch_date",
        python_callable=get_batch_date,
        execution_timeout=timedelta(minutes=2)
    )

    # Task 2: Generate database records
    generate_task = PythonOperator(
        task_id="generate_data",
        python_callable=generate_data,
        op_kwargs={
            "batch_date": "{{ ti.xcom_pull(task_ids='get_batch_date') }}"
        },
        execution_timeout=timedelta(minutes=10)
    )

    # Task 3: Extract PostgreSQL data into Parquet
    extract_task = PythonOperator(
        task_id="extract_data",
        python_callable=extract_data,
        op_kwargs={
            "batch_date": "{{ ti.xcom_pull(task_ids='get_batch_date') }}"
        },
        execution_timeout=timedelta(minutes=10),
        pool="postgres_import_pool"
    )

    # Task 4: Execute PySpark job
    spark_task = BashOperator(
        task_id="run_spark_job",
        bash_command=(
            f'bash "{PROJECT_DIR}/scripts/run_spark.sh" '
            '"{{ ti.xcom_pull(task_ids=\'get_batch_date\') }}"'
        ),
        execution_timeout=timedelta(minutes=30)
    )

    # Task dependencies
    batch_date_task >> generate_task >> extract_task >> spark_task