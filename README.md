# Supply Chain Intelligence & Real-Time Logistics Analytics Platform

A production-grade Big Data, Distributed Processing, and Real-Time Streaming platform designed for supply chain and logistics analytics. Built and optimized natively for macOS (Apple Silicon M4).

**Tech Stack:** Python, SQL, PySpark, Apache Spark, Hadoop HDFS, MapReduce, Apache Hive, Apache Kafka, Apache Airflow, Power BI, Streamlit, R.

---

## 🎯 Resume Overview & Profile Highlights

This project is architected to address three distinct industry roles:

* **For Data Engineers:** PySpark distributed ETL, physical data partitioning (`partitionBy("origin_city")`), MapReduce vs. Spark comparative benchmarks, Kafka real-time streaming, and Airflow DAG workflow orchestration.
* **For Data Analysts & BI Developers:** 5 advanced SQL business case studies (window functions `DENSE_RANK`, `NTILE`, quartile tiering), Kimball Star Schema data modeling (`fact_shipments` + 4 dimensions), and 12 enterprise DAX measures for Power BI.
* **For Product Analysts:** Order milestone conversion funnels, Customer Experience (CX) tail latency distribution (**P50, P75, P90, P95, P99**), delivery predictability index, and an executive root-cause remediation memo.

---

## 🏗️ End-to-End System Architecture

```mermaid
flowchart TD
    subgraph DataSources["1. Raw Data Ingestion Layer"]
        RawPickup["data/raw/pickup/*.parquet<br/>(6.14M records, 19 cols)"]
        RawDelivery["data/raw/delivery/*.parquet<br/>(4.51M records, 17 cols)"]
        RawBenchmark["data/expanded_5gb/<br/>(5.009 GiB, 118 Parquet files, 125M rows)"]
    end

    subgraph BatchCompute["2. Distributed Batch & Storage Layer"]
        Preprocess["scripts/preprocess_data.py<br/>(Cleaning, Haversine, 1-to-1 Join)"]
        HDFS["HDFS Distributed Storage<br/>(hdfs dfs -put, -ls)"]
        MapReduce["Hadoop MapReduce Streaming<br/>(mapper.py & reducer.py)"]
        Spark["Apache Spark / PySpark 4.3<br/>(Partitioned Parquet, Window Specs)"]
        Hive["Apache Hive 4.2.1 (Docker)<br/>(SQL Warehouse on Tez/YARN)"]
    end

    subgraph StreamingLayer["3. Real-Time Streaming Layer"]
        Kafka["Apache Kafka Broker (KRaft Mode)<br/>(Topic: logistics-events)"]
        Producer["streaming/producer.py<br/>(Historical Replay & Anomaly Injection)"]
        Consumer["streaming/consumer.py<br/>(Deduplication & State Machine)"]
        JSONL["data/streaming/events_store/<br/>(Rotating JSONL Persistent Store)"]
        LiveUI["streaming/dashboard.py<br/>(Live Auto-Refreshing Streamlit UI)"]
    end

    subgraph AnalyticsReporting["4. Business Intelligence & Product Layer"]
        Airflow["airflow/dags/logistics_batch_etl_dag.py<br/>(End-to-End Workflow Scheduling)"]
        SQLCases["sql/business_case_studies.sql<br/>(5 Executive SQL Case Studies)"]
        PowerBI["data/powerbi/ (Kimball Star Schema)<br/>(fact_shipments + 4 dim tables + DAX)"]
        ProductCX["scripts/product_funnel_analytics.py<br/>(Funnel Drop-offs & P50-P99 Latencies)"]
    end

    DataSources --> Preprocess
    Preprocess --> HDFS --> MapReduce
    Preprocess --> Spark
    Preprocess --> Hive
    Preprocess --> Producer --> Kafka --> Consumer --> JSONL
    Consumer --> LiveUI
    Airflow --> Preprocess
    Spark --> PowerBI
    Hive --> SQLCases
    Preprocess --> ProductCX
```

---

## 🛠️ Complete Tools & Ecosystem Matrix

| Tool | Ecosystem | Purpose & Implementation |
| :--- | :--- | :--- |
| **Apache Spark / PySpark** | Distributed Processing | Distributed DataFrame ETL, broadcast joins, window ranking, and partition pruning. |
| **Hadoop MapReduce** | Distributed Processing | Multi-metric streaming job (`mapper.py` and `reducer.py`) serving as performance baseline. |
| **HDFS** | Distributed Storage | Block storage and distributed replication (`/supply-chain/input/`). |
| **Apache Hive** | Data Warehouse | SQL warehouse running in Docker (`hive4`) on Apache Tez/YARN. |
| **Apache Kafka** | Real-Time Streaming | Distributed event broker managing the `logistics-events` topic. |
| **Apache Airflow** | Workflow Scheduling | Directed Acyclic Graph (`logistics_batch_etl_pipeline`) orchestrating daily execution. |
| **Microsoft Power BI** | Business Intelligence | Kimball Star Schema (`fact_shipments`, `dim_city`, `dim_courier`, `dim_date`, `dim_time_window`) + 12 DAX measures. |
| **Streamlit & Plotly** | Real-Time Monitoring | Live auto-refreshing operational dashboard tracking active orders and durations. |
| **R (ggplot2 & dplyr)**| Statistical Analytics | Visualizations of city volumes, transit durations, and SLA breach rates. |

---

## 📂 Repository Directory Layout

```text
supply-chain-logistics/
├── airflow/
│   └── dags/
│       └── logistics_batch_etl_dag.py   # Airflow workflow scheduling DAG
├── data/
│   ├── raw/                             # Original raw Parquet files (pickup & delivery)
│   ├── staging/                         # Sample fixtures (orders_sample.csv / parquet)
│   ├── processed/                       # Cleaned, integrated Parquet datasets
│   ├── powerbi/                         # Star Schema CSVs (fact_shipments, dim_city, etc.)
│   ├── expanded_5gb/                    # 5 GB large-scale benchmark Parquet files
│   └── streaming/                       # Rotating JSONL persistent event store & rejected logs
├── scripts/
│   ├── inspect_data.py                  # Profiles raw datasets and measures order overlap
│   ├── preprocess_data.py               # Cleaning, Haversine distance, and 1-to-1 join
│   ├── validate_data.py                 # Automated quality validation suite (4/4 tests pass)
│   ├── benchmark_5gb.py                 # Evaluates 125M records with provenance tracking
│   ├── spark_etl_pipeline.py            # PySpark distributed ETL and partitionBy
│   ├── spark_benchmark_comparison.py    # Side-by-side MapReduce vs. Spark benchmark
│   ├── run_sql_case_studies.py          # Executes 5 SQL business case studies
│   ├── export_powerbi_dataset.py        # Generates Kimball Star Schema tables
│   ├── product_funnel_analytics.py      # Computes conversion funnels & P50-P99 latencies
│   ├── mapper.py                        # Hadoop MapReduce multi-metric mapper
│   ├── reducer.py                       # Hadoop MapReduce multi-metric reducer
│   └── visualize_results.R              # R publication-quality ggplot2 charts
├── streaming/
│   ├── event_schema.py                  # Dataclass event schema and validation rules
│   ├── producer.py                      # Replay producer with anomaly injection
│   ├── consumer.py                      # Stream consumer, deduplicator & state tracker
│   ├── metrics.py                       # Live in-memory KPI computation engine
│   ├── storage.py                       # Rotating JSONL file storage & quarantine
│   └── dashboard.py                     # Real-time operational Streamlit dashboard
├── sql/
│   ├── analytics.sql                    # Hive DDL and analytical warehouse queries
│   └── business_case_studies.sql        # 5 Advanced SQL Business Case Studies
├── results/
│   ├── reports/                         # Inspection, validation, and case study CSVs
│   ├── mapreduce/                       # MapReduce and Spark benchmark outputs
│   └── r_visualizations/                # Generated PNG charts and summary CSVs
├── docs/
│   ├── project_audit.md                 # Complete Phase 1 technical audit
│   ├── data_dictionary.md               # Field definitions, coordinate bounds, and math
│   ├── pipeline_documentation.md        # Historical pipeline and MapReduce documentation
│   ├── realtime_pipeline.md             # Real-time Kafka and streaming documentation
│   ├── spark_vs_mapreduce_architecture.md# Spark vs MapReduce engineering interview guide
│   ├── powerbi_dashboard_guide.md       # Star Schema ER diagram & 12 DAX formulas
│   ├── airflow_orchestration.md         # Airflow topology, idempotency, and interview Q&A
│   └── product_case_study_recommendations.md# Executive product memo on SLA remediation
├── tests/
│   ├── test_preprocessing.py            # Unit tests for preprocessing & Haversine math
│   └── test_streaming.py                # Tests for schema validation, deduplication, state
├── docker-compose.yml                   # Apache Kafka broker configuration (KRaft mode)
├── requirements.txt                     # Documented dependencies
└── README.md
```

---

## ⚡ Master Execution Guide

Run these commands from `~/Documents/supply-chain-logistics` on macOS:

```bash
cd ~/Documents/supply-chain-logistics
export JAVA_HOME=/opt/homebrew/opt/openjdk@17
```

### 1. Data Analyst Track: Run SQL Business Case Studies
```bash
python3 scripts/run_sql_case_studies.py
```
*Outputs 5 executive business tables: Courier efficiency quartiles, peak hour bottlenecks, first-mile vs last-mile delay shares, inter-city velocity matrix, and metropolitan scorecard.*

### 2. BI Track: Generate Power BI Star Schema
```bash
python3 scripts/export_powerbi_dataset.py
```
*Generates `fact_shipments.csv` and 4 dimension tables in `data/powerbi/`. Refer to `docs/powerbi_dashboard_guide.md` for DAX formulas.*

### 3. Data Engineer Track: Run PySpark ETL & Benchmark
```bash
# Run PySpark distributed ETL pipeline
python3 scripts/spark_etl_pipeline.py

# Run direct MapReduce vs. Spark comparative benchmark
python3 scripts/spark_benchmark_comparison.py
```

### 4. Product Analyst Track: Run Funnel & CX Latency Analysis
```bash
python3 scripts/product_funnel_analytics.py
```
*Evaluates P50-P99 delivery latencies and conversion drop-offs. Refer to `docs/product_case_study_recommendations.md` for the executive product memo.*

### 5. Big Data & Real-Time Track: Hadoop MapReduce & Live Stream
```bash
# Run MapReduce job on HDFS
hadoop jar /opt/homebrew/Cellar/hadoop/3.5.0/libexec/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
  -input /supply-chain/input/orders_sample.csv \
  -output /supply-chain/output \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -file scripts/mapper.py \
  -file scripts/reducer.py

# Launch Real-Time Consumer
python3 streaming/consumer.py

# Launch Real-Time Producer (Historical Replay)
python3 streaming/producer.py --rate 15 --max-events 300 --inject-dupes --inject-invalids

# Launch Live Streamlit Dashboard (opens http://localhost:8501)
streamlit run streaming/dashboard.py
```

### 6. Automated Unit Tests
```bash
python3 -m unittest discover tests
```
*10/10 tests pass across Haversine math, coordinate checks, schema validation, deduplication, and out-of-order handling.*

---

## 📊 Key Verified Metrics to Quote in Interviews

* **Scale:** 10.65M raw records (6.14M pickup, 4.51M delivery) integrated into **4,306,620 validated 1-to-1 order lifecycles**.
* **Inter-City Discovery:** **73.24% of all orders are inter-city dispatches** crossing metropolitan hubs.
* **5 GB Benchmark:** 125,238,509 records evaluated at **15.86 million records/second** (649.76 MB/s) on Apple Silicon M4 with 90% replicated and 10% synthetic provenance.
* **Customer Experience (CX):** Median (P50) pickup is 113.0 minutes, while the P99 tail latency expands to **1,105.1 minutes (18.4 hours)**, representing the primary driver of customer support contacts and churn.
* **SLA Performance:** Shanghai exhibited the highest late-order rate (3.17%), while Jilin exhibited the lowest (0.00%).

---

## 👤 Author
Developed by **Shraddha Fatangare**  
Computer Engineering / Big Data Analytics Project
