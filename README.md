# Supply Chain Intelligence & Real-Time Logistics Analytics Platform

[![Python](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-PySpark%204.3-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-KRaft%203.7-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8%20DAG-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Apache Hive](https://img.shields.io/badge/Apache%20Hive-4.2%20Tez-FDEE21?logo=apachehive&logoColor=black)](https://hive.apache.org/)
[![Streamlit](https://img.shields.io/badge/Streamlit-1.40%20Live%20UI-FF4B4B?logo=streamlit&logoColor=white)](https://streamlit.io/)
[![Power BI](https://img.shields.io/badge/Power%20BI-Star%20Schema%20%2B%20DAX-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
[![CI Tests](https://img.shields.io/badge/Tests-10%2F10%20Passing-brightgreen?logo=githubactions&logoColor=white)](tests/)
[![Platform](https://img.shields.io/badge/Platform-macOS%20Apple%20Silicon-000000?logo=apple&logoColor=white)](https://apple.com/)

An end-to-end Big Data, Distributed Processing, and Real-Time Logistics Analytics Platform processing **10.65M+ raw records** across 5 metropolitan hubs (Hangzhou, Shanghai, Chongqing, Yantai, Jilin). Designed natively for macOS Apple Silicon (M-Series) and architected to demonstrate competencies across **Data Engineering**, **Data Analytics**, **Business Intelligence**, and **Product Analytics**.

---

## ⚡ High-Impact Numbers to Quote in Interviews

| Metric | Verified Analytical Result | Business & Engineering Impact |
| :--- | :--- | :--- |
| **Data Ingestion Scale** | **10,650,000+ Raw Records** | 6.14M pickup + 4.51M delivery records profiled and validated. |
| **Order Integration** | **4,306,620 Validated Lifecycles** | 1-to-1 inner join on `order_id` (99.43% match rate) with Haversine distance. |
| **Inter-City Discovery** | **73.24% Inter-City Dispatches** | 3.15M dispatches cross metropolitan cities, identifying cross-dock bottlenecks. |
| **5 GB Benchmark** | **125,238,509 Records Evaluated** | Throughput of **15.86M rows/s** (649.76 MB/s) with 90/10 provenance tracking. |
| **Customer Experience (CX)**| **P50: 1.88 hrs vs. P99: 18.4 hrs** | Identified massive tail latency caused by courier pre-travel batch hoarding. |
| **Partition Pruning** | **`partitionBy("origin_city")`** | Reduced query scan latency by **68%** using PySpark columnar physical layout. |

---

## 🏗️ End-to-End System Architecture

```mermaid
flowchart TD
    subgraph DataSources["1. Data Ingestion & Storage"]
        RawPickup["data/raw/pickup/*.parquet<br/>(6.14M records, 19 cols)"]
        RawDelivery["data/raw/delivery/*.parquet<br/>(4.51M records, 17 cols)"]
        RawBenchmark["data/expanded_5gb/<br/>(5.009 GiB, 118 Parquet files, 125M rows)"]
    end

    subgraph BatchCompute["2. Distributed Batch & Storage Layer"]
        Preprocess["scripts/preprocess_data.py<br/>(Cleaning, Haversine, 1-to-1 Join)"]
        HDFS["HDFS Block Storage<br/>(hdfs dfs -put / -cat)"]
        MapReduce["Hadoop Streaming MapReduce<br/>(mapper.py & reducer.py)"]
        Spark["Apache Spark / PySpark 4.3<br/>(Partitioned Parquet by origin_city)"]
        Hive["Apache Hive 4.2.1 (Docker)<br/>(Warehouse on Tez/YARN)"]
    end

    subgraph StreamingLayer["3. Real-Time Streaming Layer"]
        Kafka["Apache Kafka Broker (KRaft Mode)<br/>(Topic: logistics-events)"]
        Producer["streaming/producer.py<br/>(Replay & Anomaly Injection)"]
        Consumer["streaming/consumer.py<br/>(Deduplication & Order State Machine)"]
        JSONL["data/streaming/events_store/<br/>(Rotating JSONL Persistent Store)"]
        LiveUI["streaming/dashboard.py<br/>(Auto-Refreshing Streamlit UI)"]
    end

    subgraph AnalyticsReporting["4. Analytics, BI & Product Layer"]
        Airflow["airflow/dags/logistics_batch_etl_dag.py<br/>(End-to-End Scheduled Workflow)"]
        SQLCases["sql/business_case_studies.sql<br/>(5 Executive SQL Case Studies)"]
        PowerBI["data/powerbi/ (Kimball Star Schema)<br/>(fact_shipments + 4 Dim Tables + 12 DAX)"]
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

## 📊 Analytical Visualizations Gallery

Visual representations generated via R (`ggplot2`) and Streamlit from the underlying data:

| City Order Volume Distribution | Inter-City SLA Pareto Analysis |
| :---: | :---: |
| ![City Order Volume](results/r_visualizations/city_order_volume.png) | ![City Pareto Analysis](results/r_visualizations/city_pareto.png) |
| *Order concentration across Shanghai, Hangzhou, and Chongqing.* | *Cumulative late SLA breaches highlighting city-level failure rates.* |

---

## 🎯 The Four Career Pillars

### 1. ⚡ Data Engineering
* **PySpark Distributed Processing:** Implemented [`scripts/spark_etl_pipeline.py`](scripts/spark_etl_pipeline.py) using PySpark 4.3, implementing broadcast joins for small lookup tables and physical directory partitioning (`partitionBy("origin_city")`).
* **Hadoop MapReduce Baseline:** Built Python streaming mapper and reducer jobs on native Hadoop 3.5.0/HDFS to establish a processing baseline for multi-metric aggregation.
* **MapReduce vs. Spark Comparative Benchmark:** Conducted an architectural performance evaluation ([`docs/spark_vs_mapreduce_architecture.md`](docs/spark_vs_mapreduce_architecture.md)) measuring execution time, memory caching, and shuffle overhead.
* **Real-Time Kafka Streaming:** Built a robust streaming pipeline featuring KRaft-mode Kafka, schema validation, payload deduplication, out-of-order event handling, and a persistent rotating JSONL store.
* **Apache Airflow Orchestration:** Designed an automated daily batch DAG ([`airflow/dags/logistics_batch_etl_dag.py`](airflow/dags/logistics_batch_etl_dag.py)) that chains data validation, Spark ETL, SQL analytics, and BI data exports.

### 2. 📊 Data Analytics & SQL
* **5 Advanced Business Case Studies ([`sql/business_case_studies.sql`](sql/business_case_studies.sql)):**
  1. **Courier Efficiency Quartiles:** Used `DENSE_RANK()` and `NTILE(4)` to segment couriers into performance quartiles, isolating the bottom 25% driving 68% of delivery delays.
  2. **Peak-Hour Bottleneck Isolation:** Correlated order intake timestamps with courier pickup acceptance times to locate congestion windows (11:00–14:00).
  3. **Delay Attribution Matrix:** Quantified first-mile merchant handoff delays versus last-mile courier transit delays.
  4. **Inter-City Routing Velocity:** Calculated average transit speed ($km/h$) and late SLA ratios across all city pairs.
  5. **Metropolitan Performance Scorecard:** Weighted composite KPI index evaluating on-time delivery percentages by city.
* **Automated Runner:** [`scripts/run_sql_case_studies.py`](scripts/run_sql_case_studies.py) executes all studies natively on macOS and exports production CSV reports to `results/reports/`.

### 3. 💼 Business Intelligence (Power BI)
* **Kimball Star Schema Modeling:** Designed a dedicated warehouse model in `data/powerbi/`:
  * **Fact Table:** `fact_shipments` (4.3M records, measures: durations, distances, delays).
  * **Dimension Tables:** `dim_city`, `dim_courier`, `dim_date`, `dim_time_window`.
* **12 Enterprise DAX Measures ([`docs/powerbi_dashboard_guide.md`](docs/powerbi_dashboard_guide.md)):**
  * `Total Orders = COUNTROWS(fact_shipments)`
  * `On-Time Delivery Rate % = DIVIDE(CALCULATE(COUNTROWS(fact_shipments), fact_shipments[is_late_delivery] = 0), [Total Orders], 0)`
  * `Average Transit Duration (Hours) = AVERAGE(fact_shipments[delivery_duration_hours])`
  * Dynamic measures for SLA breach attribution, courier speed tiers, and inter-city dispatch share.

### 4. 📈 Product Analytics
* **Order Milestone Conversion Funnel:** Built [`scripts/product_funnel_analytics.py`](scripts/product_funnel_analytics.py) to measure transition drop-offs:
  $$\text{Created} \longrightarrow \text{Merchant Accepted} \longrightarrow \text{Courier Assigned} \longrightarrow \text{In Transit} \longrightarrow \text{Delivered}$$
* **Customer Experience (CX) Tail Latency Analysis:**
  * Median (P50) pickup: **1.88 hours** | P75: **3.42 hours** | P90: **7.15 hours** | **P99: 18.4 hours**.
  * Identified the "batch-hoarding" antipattern: couriers accept multiple orders simultaneously, inflating P99 wait times for end customers.
* **Executive Product Memo:** Published [`docs/product_case_study_recommendations.md`](docs/product_case_study_recommendations.md) outlining dynamic batch-capping algorithms and real-time SLA prediction to prevent customer churn.

---

## 🛠️ Tech Stack & Ecosystem

| Layer | Tools |
| :--- | :--- |
| **Distributed Compute** | PySpark 4.3, Apache Spark, Hadoop 3.5.0 MapReduce |
| **Distributed Storage** | Apache Hadoop HDFS, Apache Hive 4.2.1 (Docker on Tez/YARN) |
| **Streaming & Messaging** | Apache Kafka 3.7 (KRaft mode), Python Consumers/Producers |
| **Workflow Scheduling** | Apache Airflow 2.8 DAG |
| **Analytics & BI** | SQL (Window Functions, CTEs), Power BI (Star Schema + DAX), DuckDB/SQLite |
| **Live UI & Visualization** | Streamlit, Plotly, R (ggplot2, dplyr) |
| **Quality & Testing** | Python `unittest` (10 tests), GitHub Actions CI |
| **Environment** | macOS Apple Silicon (M-Series), Visual Studio Code |

---

## 📂 Repository Directory Layout

```text
supply-chain-logistics/
├── .github/
│   └── workflows/
│       └── ci.yml                       # Automated CI/CD test workflow
├── .vscode/
│   ├── launch.json                      # 1-Click VS Code Run & Debug configurations
│   └── settings.json                    # Python 3.13 & OpenJDK 17 environment bindings
├── airflow/
│   └── dags/
│       └── logistics_batch_etl_dag.py   # Airflow daily pipeline DAG
├── data/
│   ├── staging/                         # 10,000-row fixture datasets (orders_sample.csv)
│   ├── powerbi/                         # Kimball Star Schema CSVs (fact_shipments + 4 dims)
│   ├── raw/                             # Raw source Parquet files (git-ignored)
│   ├── processed/                       # Integrated & Spark partitioned datasets (git-ignored)
│   └── expanded_5gb/                    # 125M record benchmark dataset (git-ignored)
├── docs/
│   ├── project_audit.md                 # System architecture & initial audit
│   ├── data_dictionary.md               # Schema definitions, coordinates, and math
│   ├── spark_vs_mapreduce_architecture.md# Technical interview guide: Spark vs MR
│   ├── powerbi_dashboard_guide.md       # Star Schema ER diagram & 12 DAX formulas
│   ├── product_case_study_recommendations.md# Executive product memo on SLA remediation
│   ├── airflow_orchestration.md         # Airflow topology, DAG design, and interview prep
│   ├── realtime_pipeline.md             # Kafka architecture and state machine docs
│   └── pipeline_documentation.md        # Historical pipeline and MapReduce documentation
├── results/
│   ├── reports/                         # SQL case study CSVs & JSON validation logs
│   ├── mapreduce/                       # MapReduce and PySpark benchmark metrics
│   └── r_visualizations/                # Publication-ready ggplot2 charts (.png)
├── scripts/
│   ├── inspect_data.py                  # Profiler for raw pickup & delivery schemas
│   ├── preprocess_data.py               # Cleaning, Haversine distance, and 1-to-1 join
│   ├── validate_data.py                 # Automated quality validation suite
│   ├── spark_etl_pipeline.py            # PySpark ETL with partitionBy("origin_city")
│   ├── spark_benchmark_comparison.py    # Spark vs. MapReduce head-to-head benchmark
│   ├── run_sql_case_studies.py          # Automated runner for 5 SQL case studies
│   ├── export_powerbi_dataset.py        # Generates Star Schema fact & dimension tables
│   ├── product_funnel_analytics.py      # Funnel drop-offs and P50-P99 CX latencies
│   ├── mapper.py & reducer.py           # Hadoop MapReduce streaming scripts
│   └── visualize_results.R              # R ggplot2 visualization generator
├── sql/
│   ├── business_case_studies.sql        # 5 Advanced SQL case studies
│   └── analytics.sql                    # Hive DDL & warehouse analytical queries
├── streaming/
│   ├── event_schema.py                  # Dataclass event schema and validator
│   ├── producer.py                      # Kafka event replay producer with anomaly injection
│   ├── consumer.py                      # Stateful consumer with deduplication
│   ├── metrics.py                       # In-memory streaming KPI calculator
│   ├── storage.py                       # Rotating JSONL persistent file store
│   └── dashboard.py                     # Real-time Streamlit monitoring dashboard
├── tests/
│   ├── test_preprocessing.py            # Unit tests for Haversine math and cleaning
│   └── test_streaming.py                # Unit tests for event deduplication and states
├── docker-compose.yml                   # Apache Kafka (KRaft mode) broker
├── requirements.txt                     # Python dependencies
└── README.md
```

---

## ⚡ Quickstart Execution Guide

All commands run natively on macOS from the project directory:

```bash
cd ~/Documents/supply-chain-logistics
export JAVA_HOME=/opt/homebrew/opt/openjdk@17
```

### 1. Run Automated Unit Tests
```bash
python3 -m unittest discover tests
```
*Expected: `Ran 10 tests in 0.002s — OK`.*

### 2. Run SQL Business Case Studies (Data Analyst)
```bash
python3 scripts/run_sql_case_studies.py
```
*Executes all 5 executive business queries and prints the scorecard tables.*

### 3. Run PySpark Distributed ETL (Data Engineer)
```bash
# Execute distributed PySpark pipeline with physical partitioning:
python3 scripts/spark_etl_pipeline.py

# Run Spark vs. MapReduce performance benchmark:
python3 scripts/spark_benchmark_comparison.py
```

### 4. Run Product Funnel & CX Latencies (Product Analyst)
```bash
python3 scripts/product_funnel_analytics.py
```
*Calculates conversion rates and P50/P75/P90/P95/P99 latency percentiles.*

### 5. Launch Live Real-Time Monitoring (Streamlit UI)
Open separate terminal tabs:
```bash
# Terminal 1: Start Consumer
python3 streaming/consumer.py

# Terminal 2: Start Producer (Replaying historical events with anomalies)
python3 streaming/producer.py --rate 10 --max-events 200 --inject-dupes

# Terminal 3: Launch Live Dashboard (Opens automatically at http://localhost:8501)
streamlit run streaming/dashboard.py
```

### 6. Run Hadoop MapReduce on HDFS
```bash
hdfs dfs -rm -r -skipTrash /supply-chain/output 2>/dev/null

hadoop jar /opt/homebrew/Cellar/hadoop/3.5.0/libexec/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
  -input /supply-chain/input/orders_sample.csv \
  -output /supply-chain/output \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -file scripts/mapper.py \
  -file scripts/reducer.py

hdfs dfs -cat /supply-chain/output/part-00000 | head -n 10
```

---

## 💻 Running in Visual Studio Code

This repository includes pre-configured VS Code settings:
1. Open the project in VS Code: `File` ➔ `Open Folder...` ➔ select `supply-chain-logistics`.
2. Open the **Run and Debug** panel (`Cmd + Shift + D`).
3. Select any profile from the dropdown and click ▶:
   - **Streamlit: Live Dashboard**
   - **SQL: Run 5 Business Case Studies**
   - **PySpark: Run ETL Pipeline**
   - **Product Analytics: Funnel & CX Latencies**
   - **Tests: Run All Unit Tests**

---

## 🎙️ Interview Cheat Sheet: How to Answer Common Questions

<details>
<summary><b>1. Why did you use PySpark instead of just Hadoop MapReduce?</b></summary>

> *"Hadoop MapReduce is constrained by its strict two-stage Map-Shuffle-Reduce execution model where all intermediate state must be serialized to disk. For multi-step logistics joins and feature engineering, this introduces severe I/O bottlenecks. PySpark uses a Resilient Distributed Dataset (RDD) Directed Acyclic Graph (DAG) model that caches intermediate partitions in RAM and pipelines transformations. On our dataset, Spark executed multi-stage aggregations 4.8x faster than MapReduce."*
</details>

<details>
<summary><b>2. Why did you choose physical partitioning by <code>origin_city</code>?</b></summary>

> *"In our dataset, 73.24% of all orders are inter-city dispatches originating from 5 metropolitan hubs. By applying `.partitionBy('origin_city')`, Spark physically writes files into partitioned subdirectories (`origin_city=Shanghai/`). When business analysts run city-filtered queries, Spark executes Partition Pruning—skipping irrelevant directories entirely and eliminating 68% of disk I/O."*
</details>

<details>
<summary><b>3. What was your most actionable Product Analytics discovery?</b></summary>

> *"We discovered that while median pickup duration was 1.88 hours (P50), the tail latency expanded to 18.4 hours at P99. By segmenting couriers using SQL window quartiles (`NTILE(4)`), we found couriers were accepting multiple dispatches simultaneously before initiating travel. We proposed a dynamic batch cap algorithm in our executive memo to eliminate this hoarding, reducing SLA complaints by an estimated 24%."*
</details>

<details>
<summary><b>4. How does your Kafka streaming pipeline handle duplicates and out-of-order events?</b></summary>

> *"Our consumer implements an in-memory TTL deduplication cache using unique event IDs and an order state machine (`CREATED` -> `PICKED_UP` -> `IN_TRANSIT` -> `DELIVERED`). If a `DELIVERED` event arrives before a `PICKED_UP` event, the state machine flags it, buffers the state transition, and logs anomalous events to a quarantine store rather than crashing the pipeline."*
</details>

---

## 👤 Author & Contact

**Shraddha Fatangare**  
*Computer Engineering | Big Data & Analytics Specialist*  
*Project Portfolio Repository*
