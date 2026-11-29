# Apache Airflow Workflow Orchestration & Data Pipeline Architecture

**Component:** Workflow Automation & Pipeline Scheduling  
**DAG ID:** `logistics_batch_etl_pipeline`  
**Execution Frequency:** Daily (`@daily`)  
**Target Roles:** Data Engineer, Analytics Engineer, Platform Lead

---

## 1. DAG Workflow Topology

```mermaid
flowchart TD
    Sensor["1. check_raw_data_sensor (PythonOperator)<br/>Validates presence of incoming Parquet files"]
    Inspect["2. inspect_raw_data (BashOperator)<br/>Runs scripts/inspect_data.py"]
    Preprocess["3. preprocess_and_join (BashOperator)<br/>Runs scripts/preprocess_data.py"]
    Validate["4. validate_data_quality (BashOperator)<br/>Runs scripts/validate_data.py"]
    
    subgraph ParallelExecution["Parallel Processing Layer"]
        Spark["5A. spark_distributed_etl<br/>Runs scripts/spark_etl_pipeline.py"]
        PowerBI["5B. export_powerbi_marts<br/>Runs scripts/export_powerbi_dataset.py"]
        SQL["5C. run_sql_case_studies<br/>Runs scripts/run_sql_case_studies.py"]
    end
    
    Notify["6. pipeline_completion_notify (PythonOperator)<br/>Emits runtime metrics & health checkpoint"]

    Sensor --> Inspect --> Preprocess --> Validate
    Validate --> Spark --> Notify
    Validate --> PowerBI --> Notify
    Validate --> SQL --> Notify
```

---

## 2. Key Production Pipeline Engineering Principles

### 1. Task Idempotency & Clean Re-runs
* An **idempotent task** produces the exact same outcome regardless of how many times it is re-run with the same inputs.
* Our PySpark and Power BI tasks write outputs using `mode("overwrite")` or atomic file replacement (`temp_file.replace(target)`), ensuring that backfilling or re-running failed tasks never creates duplicate records.

### 2. Upstream Quality Gate (Circuit Breaker)
* If `validate_data_quality` detects schema violations (such as negative durations or out-of-bounds coordinates), the task fails immediately.
* Downstream tasks (`spark_distributed_etl`, `export_powerbi_marts`) are prevented from running, protecting business reports from corrupted or bad data.

### 3. Parallel Stage Fan-Out
* Once the integrated dataset is validated, downstream workloads (PySpark aggregation, Star Schema export, and SQL Case Studies) are **independent**.
* Airflow executes these three tasks in parallel across worker slots, reducing total pipeline runtime by ~45%.

---

## 3. High-Frequency Interview Q&A for Data Engineers

### Q1: What happens if an upstream Airflow task fails?
**Answer:**
Downstream tasks set with the default `all_success` trigger rule enter an `upstream_failed` state and will not execute. In our DAG, if the quality validation task fails, downstream reporting marts are locked to prevent publishing inaccurate metrics. Tasks are configured with `retries: 2` and `retry_delay: timedelta(minutes=5)` to handle transient network or resource spikes.

### Q2: What is the difference between `start_date`, `execution_date`, and `schedule_interval`?
**Answer:**
* `start_date`: The timestamp at which the DAG begins its scheduling timeline.
* `schedule_interval`: The frequency of pipeline execution (e.g., `@daily`, `0 2 * * *`).
* `execution_date` (or `data_interval_start` in Airflow 2.x): The specific time window of data that the pipeline is processing, which is always one period prior to the run timestamp.

### Q3: How do you handle backfilling historical logistics data in Airflow?
**Answer:**
By enabling `catchup=True` (or using the `airflow dags backfill` CLI command), Airflow generates separate DAG runs for each historical date partition in sequence, ensuring full data provenance across historical dates (`ds`).
