"""
airflow/dags/logistics_batch_etl_dag.py
Phase 4: Production Apache Airflow Workflow Scheduling DAG.

DAG: logistics_batch_etl_pipeline
Schedule: Daily (@daily)
Owner: Data Platform & Analytics Engineering

Orchestration Workflow:
  check_raw_data_sensor 
           │
           ▼
    inspect_raw_data
           │
           ▼
    preprocess_and_join
           │
           ▼
    validate_data_quality
           │
     ┌─────┴────────────────────────┐
     ▼                              ▼                              ▼
spark_distributed_etl     export_powerbi_marts       run_sql_case_studies
     │                              │                              │
     └─────┬────────────────────────┘                              │
           ▼                                                       ▼
                       pipeline_completion_notify
"""

from datetime import datetime, timedelta
import os
from pathlib import Path

# Note: Airflow imports are safeguarded so the script can be loaded / tested standalone
try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
    from airflow.operators.python import PythonOperator
except ImportError:
    # Standalone mock class for local testing and validation when airflow package is not installed
    class DAG:
        def __init__(self, *args, **kwargs):
            self.dag_id = args[0] if args else kwargs.get("dag_id")
        def __enter__(self): return self
        def __exit__(self, *args): pass
    class BashOperator:
        def __init__(self, *args, **kwargs):
            self.task_id = kwargs.get("task_id")
        def __rshift__(self, other): return other
        def __rrshift__(self, other): return self
    class PythonOperator(BashOperator):
        pass

PROJECT_DIR = "/Users/shraddhafatangare/Documents/supply-chain-logistics"

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=30),
}


def verify_raw_data_sensor():
    """Verify raw incoming pickup and delivery files exist and have non-zero size."""
    p_path = Path(PROJECT_DIR) / "data" / "raw" / "pickup"
    d_path = Path(PROJECT_DIR) / "data" / "raw" / "delivery"
    
    p_files = list(p_path.glob("*.parquet"))
    d_files = list(d_path.glob("*.parquet"))
    
    if not p_files or not d_files:
        raise ValueError(f"Data Sensor Failed: Missing raw Parquet files in {p_path} or {d_path}")
    
    total_size_mb = sum(f.stat().st_size for f in p_files + d_files) / (1024 * 1024)
    print(f"[Airflow Sensor] Raw data verified: {len(p_files) + len(d_files)} files ({total_size_mb:.2f} MB).")
    return True


def pipeline_success_notifier():
    """Emits pipeline success telemetry and runtime logs."""
    timestamp = datetime.now().isoformat()
    print(f"[Airflow Notification] Logistics Analytics Pipeline completed successfully at {timestamp}.")
    return {"status": "SUCCESS", "timestamp": timestamp}


with DAG(
    dag_id="logistics_batch_etl_pipeline",
    default_args=default_args,
    description="End-to-End Supply Chain Big Data Ingestion, PySpark ETL, and Warehouse Loading",
    schedule_interval="@daily",
    start_date=datetime(2023, 10, 1),
    catchup=False,
    tags=["logistics", "supply-chain", "pyspark", "powerbi", "analytics"],
) as dag:

    # Task 1: Data Arrival Sensor
    task_sensor_raw_data = PythonOperator(
        task_id="check_raw_data_sensor",
        python_callable=verify_raw_data_sensor,
    )

    # Task 2: Data Profiling & Null Audit
    task_inspect_data = BashOperator(
        task_id="inspect_raw_data",
        bash_command=f"cd {PROJECT_DIR} && python3 scripts/inspect_data.py",
    )

    # Task 3: Cleaning, Feature Calculation & 1-to-1 Join
    task_preprocess_data = BashOperator(
        task_id="preprocess_and_join",
        bash_command=f"cd {PROJECT_DIR} && python3 scripts/preprocess_data.py",
    )

    # Task 4: Automated Data Quality Validation
    task_validate_data = BashOperator(
        task_id="validate_data_quality",
        bash_command=f"cd {PROJECT_DIR} && python3 scripts/validate_data.py",
    )

    # Task 5A: Distributed PySpark ETL & Partitioning
    task_pyspark_etl = BashOperator(
        task_id="spark_distributed_etl",
        bash_command=f"cd {PROJECT_DIR} && python3 scripts/spark_etl_pipeline.py",
    )

    # Task 5B: Export Star Schema Datasets for Power BI
    task_export_powerbi = BashOperator(
        task_id="export_powerbi_marts",
        bash_command=f"cd {PROJECT_DIR} && python3 scripts/export_powerbi_dataset.py",
    )

    # Task 5C: Execute Advanced SQL Business Analytics Case Studies
    task_run_sql_case_studies = BashOperator(
        task_id="run_sql_case_studies",
        bash_command=f"cd {PROJECT_DIR} && python3 scripts/run_sql_case_studies.py",
    )

    # Task 6: Completion Telemetry & Alerts
    task_pipeline_success = PythonOperator(
        task_id="pipeline_completion_notify",
        python_callable=pipeline_success_notifier,
    )

    # Task Dependency Orchestration
    (
        task_sensor_raw_data 
        >> task_inspect_data 
        >> task_preprocess_data 
        >> task_validate_data 
        >> [task_pyspark_etl, task_export_powerbi, task_run_sql_case_studies] 
        >> task_pipeline_success
    )
