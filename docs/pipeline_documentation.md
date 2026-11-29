# Historical Big Data Pipeline Documentation

**Component:** Historical Logistics Batch Analytics  
**Technologies:** Python (Pandas/PyArrow), Apache Hadoop 3.5.0 (HDFS & MapReduce), Apache Hive 4.2.1, R 4.6.1 (ggplot2/dplyr)

---

## 1. Preprocessing Architecture

The historical analytics pipeline ingests raw parquet logs and transforms them into analysis-ready datasets.

```
data/raw/pickup/*.parquet (6.14M rows)  ──┐
                                          ├──> scripts/preprocess_data.py
data/raw/delivery/*.parquet (4.51M rows)──┘           │
                                                      ├──> data/processed/pickup_clean.parquet
                                                      ├──> data/processed/delivery_clean.parquet
                                                      ├──> data/processed/orders_integrated.parquet
                                                      └──> data/staging/orders_sample.csv
```

### Cleaning & Quality Filtering Rules
1. **Geographic Bounding Box:** Filters coordinates to mainland China (`18.0 <= lat <= 54.0`, `73.0 <= lng <= 135.0`).
2. **Chronological Validity:** Excludes records with negative durations (`pickup_time < accept_time` or `delivery_time < accept_time`).
3. **Outlier Cap:** Discards single-stage operational durations exceeding 24 hours (1,440 minutes).
4. **Order Lifecycle Join:** Performs a 1-to-1 inner join on `order_id` between origin pickup and destination delivery records, capturing 4,306,620 completed lifecycles.

### Feature Calculations
- **`pickup_duration_min`:** `(pickup_time - accept_time)` in minutes.
- **`delivery_duration_min`:** `(delivery_time - accept_time)` in minutes.
- **`pickup_delay_min`:** `(pickup_time - time_window_end)` in minutes.
- **`is_late_pickup`:** `1` if `pickup_delay_min > 0`, else `0`.
- **`pickup_gps_dist_km` / `delivery_gps_dist_km`:** Haversine great-circle distance between planned destination and actual courier GPS device reading.

---

## 2. Hadoop MapReduce Execution

### Scripts
- **Mapper (`scripts/mapper.py`):** Reads CSV rows, extracts `origin_city`, `pickup_duration_min`, `delivery_duration_min`, and `is_late_pickup`, emitting tab-separated tuples.
- **Reducer (`scripts/reducer.py`):** Aggregates order count, calculates average durations, and computes late-order SLA breach percentages per city.

### Execution Command
```bash
JAVA_HOME=/opt/homebrew/opt/openjdk@17 hadoop jar /opt/homebrew/Cellar/hadoop/3.5.0/libexec/share/hadoop/tools/lib/hadoop-streaming-3.5.0.jar \
  -input file://$(pwd)/data/staging/orders_sample.csv \
  -output file://$(pwd)/results/mapreduce/job_output \
  -mapper "python3 scripts/mapper.py" \
  -reducer "python3 scripts/reducer.py" \
  -file $(pwd)/scripts/mapper.py \
  -file $(pwd)/scripts/reducer.py
```

### Verified Output Sample
```text
Chongqing    1869    156.63    148.48    34    1.82%
Hangzhou     3549    165.14    150.40    64    1.80%
Jilin         466    136.84    143.17     0    0.00%
Shanghai     2334    168.78    150.74    74    3.17%
Yantai       1782    154.00    147.86     4    0.22%
```

---

## 3. Apache Hive SQL Warehouse

### Setup & DDL
Hive is running inside Docker container `hive4` on port 10000. Data is queried using HiveQL via Beeline:

```sql
CREATE DATABASE IF NOT EXISTS supply_chain;
USE supply_chain;

CREATE EXTERNAL TABLE IF NOT EXISTS supply_chain.logistics_orders (
    order_id BIGINT,
    pickup_region_id BIGINT,
    origin_city STRING,
    pickup_courier_id BIGINT,
    pickup_accept_time STRING,
    pickup_time STRING,
    time_window_start STRING,
    time_window_end STRING,
    pickup_lat DOUBLE,
    pickup_lng DOUBLE,
    pickup_duration_min DOUBLE,
    pickup_delay_min DOUBLE,
    is_late_pickup INT,
    pickup_gps_dist_km DOUBLE,
    pickup_ds BIGINT,
    delivery_region_id BIGINT,
    destination_city STRING,
    delivery_courier_id BIGINT,
    delivery_accept_time STRING,
    delivery_time STRING,
    delivery_lat DOUBLE,
    delivery_lng DOUBLE,
    delivery_duration_min DOUBLE,
    delivery_gps_dist_km DOUBLE,
    delivery_ds BIGINT,
    total_transit_min DOUBLE,
    is_intercity INT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
TBLPROPERTIES ("skip.header.line.count"="1");
```

### Analytical Queries (`sql/analytics.sql`)
1. **City Volumes & Market Share:** `COUNT(*) * 100.0 / SUM(COUNT(*)) OVER()`.
2. **Operational Durations:** `AVG(pickup_duration_min)`, `AVG(delivery_duration_min)` grouped by city.
3. **Inter-City Routing Matrix:** Volume and average transit hours between origin and destination cities.
4. **Courier Productivity & SLAs:** Dispatches handled and on-time performance by courier.
5. **GPS Telemetry Audit:** Satellite signal coverage and location drift analysis.

---

## 4. 5 GB Benchmark Processing

The 5.009 GiB benchmark dataset in `data/expanded_5gb/` (118 Parquet files, 125,238,509 rows) was audited:
- **Provenance Breakdown:** 90.0% Replicated Source, 10.0% Synthetic Variant.
- **MacBook Air M4 Throughput:** 15.86 million records/second (649.76 MB/s).
- **Execution Mode:** Multi-core local runner (single-machine benchmark).
