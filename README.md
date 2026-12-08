# Daily Data Pipeline using Apache Airflow, PostgreSQL & PySpark

## 1. Project Overview

This project implements an automated daily data pipeline using **Apache Airflow, PostgreSQL, Python, and PySpark**.

The pipeline generates data, stores it in PostgreSQL, extracts the data into Parquet files, processes it using PySpark, and saves the final aggregated results.

Apache Airflow manages the complete workflow by executing tasks in a defined sequence. The pipeline supports both scheduled execution and manual runs for a specific batch date.

### Key Features

- Automated daily pipeline orchestration using Apache Airflow.
- Data generation and storage in PostgreSQL.
- Extraction of relational data into Parquet format.
- Distributed data processing using PySpark.
- Data joining and revenue calculation.
- Aggregation of results by city and product category.
- Batch-date-based input and output organization.
- Task retries and execution monitoring through Airflow.

---

## 2. Technologies Used

| Technology | Purpose |
|---|---|
| Python | Data generation and pipeline scripts |
| Apache Airflow | Workflow orchestration and scheduling |
| PostgreSQL | Relational database for storing generated data |
| PySpark | Data processing and aggregation |
| Apache Parquet | Columnar storage format |
| Docker | Running PostgreSQL in a container |
| Linux | Development and execution environment |

---

## 3. Pipeline Architecture

The pipeline follows a sequential execution process managed by Airflow.

### Workflow

1. **Airflow Trigger**  
   The DAG starts either through its configured schedule or a manual trigger.

2. **Get Batch Date**  
   The pipeline determines the batch date. For manual runs, the date can be provided through DAG configuration.

3. **Generate Data**  
   Python generates customer, product, and transaction records and inserts them into PostgreSQL. Customer and product master data are maintained, while new batch data is generated for the requested date.

4. **Extract Data**  
   Data is extracted from PostgreSQL and stored as Parquet files in a date-specific input directory.

5. **PySpark Processing**  
   PySpark reads the Parquet files and joins transactions with customer and product data.

6. **Revenue Calculation**  
   Revenue is calculated using:

   `Revenue = Quantity × Price`

7. **Aggregation**  
   Results are grouped by city and product category. The pipeline calculates total transactions, total quantity, and total revenue.

8. **Save Output**  
   The aggregated results are written to a date-specific output directory in Parquet format.

9. **DAG Completion**  
   Once all tasks finish successfully, Airflow marks the DAG run as successful.

### Pipeline Flow Diagram

```mermaid
flowchart TD
    A["Airflow Trigger<br/>Scheduled / Manual"] --> B["Get Batch Date"]
    B --> C["Generate Data"]
    C --> D[("PostgreSQL")]
    D --> E["Extract Data"]
    E --> F[("Input Parquet Files")]
    F --> G["PySpark Processing"]
    G --> H["Join Customer, Product<br/>and Transaction Data"]
    H --> I["Calculate Revenue"]
    I --> J["Aggregate by City<br/>and Category"]
    J --> K[("Output Parquet Files")]
    K --> L["Airflow DAG Success"]
```

---

## 4. Airflow DAG

Airflow is responsible for managing the execution order, dependencies, retries, and monitoring of the pipeline.

**DAG ID:** `daily_data_pipeline`

### Task Sequence

```text
daily_data_pipeline
        |
        v
  get_batch_date
        |
        v
  generate_data
        |
        v
  extract_data
        |
        v
  run_spark_job
```

### Task Description

| Task | Description |
|---|---|
| `get_batch_date` | Determines the batch date and passes it to downstream tasks using XCom. |
| `generate_data` | Generates and inserts batch data into PostgreSQL. |
| `extract_data` | Extracts database tables into Parquet files. |
| `run_spark_job` | Executes the PySpark processing script using `spark-submit`. |

### Airflow Configuration

- **Executor:** LocalExecutor
- **Catchup:** Disabled
- **Maximum Active Runs:** 1
- **Retries:** 2
- **Retry Delay:** 5 minutes
- **Timezone:** Asia/Kolkata
- **Scheduling:** Configurable through the DAG's cron expression.

The `max_active_runs=1` setting prevents multiple DAG runs from executing simultaneously.

With `catchup=False`, Airflow does not automatically create runs for all missed schedule intervals.

### Successful Runs

<img width="1831" height="619" alt="image" src="https://github.com/user-attachments/assets/4e377659-40c0-43aa-b64e-e3f54e4b8363" />

<img width="1805" height="669" alt="image" src="https://github.com/user-attachments/assets/d3b461a0-d19c-428a-8209-d784a52868b3" />

---

## 5. Process Tree

The pipeline runs through multiple processes. Airflow manages the workflow, while the Spark job runs as a separate process through `spark-submit`.

The process tree helps visualize how the components execute on the system.

### Process Tree Screenshot

<img width="1545" height="650" alt="image" src="https://github.com/user-attachments/assets/ba1732ef-2871-4d37-b5e7-5a03545f42a6" />

<img width="1547" height="807" alt="image" src="https://github.com/user-attachments/assets/0b0422f4-3569-4025-aa82-efbbbd6f6f88" />

### Main Components

- **Airflow Standalone:** Starts the Airflow components required to run the application.
- **Airflow Scheduler:** Checks the DAG schedule and manages task execution.
- **Airflow DAG/Task Processes:** Execute Python and Bash tasks.
- **Bash Process:** Runs the Spark shell script.
- **Spark Submit:** Starts the Spark application.
- **Spark Driver:** Coordinates the Spark job and its execution.
- **Java Processes:** Run the Spark engine.

The Spark job is executed locally using:

```bash
spark-submit --master 'local[2]'
```

This configures Spark to use two local execution threads.

---

## 6. Data Generation and Storage

The pipeline uses Python scripts to generate data and store it in PostgreSQL.

### Database Tables

| Table | Description |
|---|---|
| `customers` | Customer information, including customer ID and city. |
| `products` | Product information, including product ID, category, and price. |
| `transactions` | Transaction records containing customer ID, product ID, quantity, and transaction date. |

### Batch-Based Generation

Data generation is controlled by the batch date.

- Customer records are added for each new batch date.
- Product master data is created once and reused.
- New transactions are generated for the requested batch date.
- Re-running an already processed batch date does not generate duplicate records for that date.

This helps maintain consistency when a DAG run is retried or manually triggered again.

---

## 7. Data Extraction

The extraction script reads data from PostgreSQL using Python and exports it into Parquet format.

The extracted data is stored in a separate directory for each batch date.

### Input Directory Structure

```text
data/
└── input/
    └── 2026-12-08/
        ├── customers.parquet
        ├── products.parquet
        └── transactions.parquet
```

Each batch date has its own input directory.

The customer and product data are extracted for joining, while transactions are filtered using the selected batch date.

### Why Parquet?

Parquet is a columnar storage format that provides efficient storage and reading for analytical workloads.

It is suitable for Spark processing because Spark can read Parquet files directly.

---

## 8. PySpark Processing

After extraction, Airflow executes the Spark processing script using the `spark-submit` command.

### Processing Steps

**1. Read Parquet Files**

PySpark reads:

- `customers.parquet`
- `products.parquet`
- `transactions.parquet`

**2. Join Data**

Transactions are joined with customer data using `customer_id`.

The resulting data is then joined with product data using `product_id`.

**3. Calculate Revenue**

A new column is created:

```python
revenue = quantity * price
```

**4. Aggregate Data**

The joined dataset is grouped by:

- City
- Product Category

The following metrics are calculated:

- Total Transactions
- Total Quantity
- Total Revenue

**5. Write Output**

The final aggregated DataFrame is saved in Parquet format.

---

## 9. Final Output

The processed results are stored in a separate output directory for each batch date.

### Output Directory Structure

```text
data/
└── output/
    └── 2026-12-08/
        ├── part-*.parquet
        └── _SUCCESS
```

The `_SUCCESS` file indicates that the Spark output write operation completed successfully.

### Output Columns

| Column | Description |
|---|---|
| `city` | Customer city |
| `category` | Product category |
| `total_transactions` | Distinct transaction count |
| `total_quantity` | Total quantity sold |
| `total_revenue` | Total calculated revenue |

---

## 10. Project Structure

```text
daily-data-pipeline/
│
├── airflow/
│   └── dags/
│       └── daily_pipeline.py
│
├── scripts/
│   ├── generate_data.py
│   ├── extract_data.py
│   └── run_spark.sh
│
├── pyspark/
│   └── process_data.py
│
├── data/
│   ├── input/
│   └── output/
│
├── images/
│   ├── process-tree.png
│   ├── successful-run.png
│   └── output-files.png
│
├── .gitignore
└── README.md
```

---

## 11. How to Run the Project

### Prerequisites

Make sure the following are installed:

- Python
- Java
- Apache Airflow
- Apache Spark
- Docker
- PostgreSQL Docker container configured for the project

### Step 1: Start PostgreSQL

```bash
docker start pipeline-postgres
```

### Step 2: Navigate to Project Directory

```bash
cd ~/daily-data-pipeline
```

### Step 3: Activate Virtual Environment

```bash
source .venv/bin/activate
```

### Step 4: Configure Airflow DAG Folder

```bash
export AIRFLOW__CORE__DAGS_FOLDER="$HOME/daily-data-pipeline/airflow/dags"
```

### Step 5: Start Airflow

```bash
airflow standalone
```

Airflow will start the required components.

Open the Airflow UI:

`http://localhost:8080`

### Step 6: Enable the DAG

Find `daily_data_pipeline` in the Airflow UI and enable it.

### Step 7: Trigger a Manual Run

To run the pipeline for a specific batch date:

```bash
airflow dags trigger daily_data_pipeline --conf '{"batch_date":"2026-12-08"}'
```

The pipeline will execute the tasks in the configured order.

### Scheduled Execution

The DAG can also execute automatically according to the cron schedule configured in `daily_pipeline.py`.

---

## 12. Monitoring and Execution

Airflow provides visibility into the complete pipeline execution.

From the Airflow UI, you can:

- Check DAG run status.
- Monitor individual task status.
- View task execution logs.
- Identify failed tasks.
- Retry failed tasks.
- Track execution history.

A successful execution means all tasks in the DAG have completed successfully and the final Spark output has been written.

---

## 13. Error Handling and Reliability

The pipeline includes basic reliability configurations:

- **Task Retries:** Failed tasks can be retried automatically.
- **Retry Delay:** A delay is configured between retries.
- **Task Dependencies:** Downstream tasks execute only after their upstream tasks succeed.
- **Idempotent Data Generation:** Re-running a batch date does not generate duplicate batch records.
- **Output Overwrite:** Spark overwrites the output directory for the same batch date.

These configurations help make the pipeline easier to monitor and rerun.

---

## 14. Conclusion

This project demonstrates an end-to-end batch data engineering workflow using Apache Airflow, PostgreSQL, and PySpark.

It covers data generation, relational database storage, Parquet extraction, distributed data processing, aggregation, and workflow orchestration.

The final results are organized by batch date, while Airflow provides scheduling, task management, and execution monitoring.
