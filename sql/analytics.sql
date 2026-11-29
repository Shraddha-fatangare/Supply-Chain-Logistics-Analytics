-- ====================================================================
-- Supply Chain & Logistics Analytics — Apache Hive SQL Warehouse
-- Database: supply_chain
-- Table: logistics_orders
-- ====================================================================

CREATE DATABASE IF NOT EXISTS supply_chain;
USE supply_chain;

-- Drop prior table if exists to allow clean schema refresh
DROP TABLE IF EXISTS supply_chain.logistics_orders;

-- 1. Create table matching preprocessed integrated order schema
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

-- 2. Load preprocessed data into Hive table
LOAD DATA LOCAL INPATH '/opt/hive/orders_sample.csv' OVERWRITE INTO TABLE supply_chain.logistics_orders;

-- ====================================================================
-- Analytical Queries
-- ====================================================================

-- Query 1: Order volume by origin city
SELECT 
    origin_city,
    COUNT(*) AS total_orders,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER(), 2) AS pct_share
FROM supply_chain.logistics_orders
GROUP BY origin_city
ORDER BY total_orders DESC;

-- Query 2: Average pickup and delivery duration by city
SELECT 
    origin_city,
    COUNT(*) AS total_orders,
    ROUND(AVG(pickup_duration_min), 2) AS avg_pickup_duration_min,
    ROUND(AVG(delivery_duration_min), 2) AS avg_delivery_duration_min,
    ROUND(MAX(pickup_duration_min), 2) AS max_pickup_duration_min,
    ROUND(MAX(delivery_duration_min), 2) AS max_delivery_duration_min
FROM supply_chain.logistics_orders
GROUP BY origin_city
ORDER BY avg_delivery_duration_min DESC;

-- Query 3: Inter-city supply chain routing matrix (Origin -> Destination)
SELECT 
    origin_city,
    destination_city,
    COUNT(*) AS routed_orders,
    ROUND(AVG(total_transit_min) / 60.0, 2) AS avg_transit_hours
FROM supply_chain.logistics_orders
GROUP BY origin_city, destination_city
ORDER BY routed_orders DESC
LIMIT 15;

-- Query 4: Courier performance summary (Top 10 couriers by volume)
SELECT 
    pickup_courier_id AS courier_id,
    origin_city,
    COUNT(*) AS orders_handled,
    ROUND(AVG(pickup_duration_min), 2) AS avg_pickup_min,
    SUM(is_late_pickup) AS late_pickups,
    ROUND(SUM(is_late_pickup) * 100.0 / COUNT(*), 2) AS late_rate_pct
FROM supply_chain.logistics_orders
GROUP BY pickup_courier_id, origin_city
HAVING COUNT(*) >= 10
ORDER BY orders_handled DESC
LIMIT 10;

-- Query 5: SLA late-pickup rates by city
SELECT 
    origin_city,
    COUNT(*) AS total_dispatches,
    SUM(is_late_pickup) AS late_pickups,
    ROUND(SUM(is_late_pickup) * 100.0 / COUNT(*), 2) AS late_rate_pct,
    ROUND(AVG(pickup_delay_min), 2) AS avg_delay_min
FROM supply_chain.logistics_orders
GROUP BY origin_city
ORDER BY late_rate_pct DESC;

-- Query 6: Data quality and telemetry GPS audit
SELECT 
    origin_city,
    COUNT(*) AS total_orders,
    SUM(CASE WHEN pickup_gps_dist_km IS NOT NULL THEN 1 ELSE 0 END) AS orders_with_pickup_gps,
    ROUND(SUM(CASE WHEN pickup_gps_dist_km IS NOT NULL THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS pickup_gps_coverage_pct,
    ROUND(AVG(pickup_gps_dist_km), 3) AS avg_pickup_gps_drift_km
FROM supply_chain.logistics_orders
GROUP BY origin_city
ORDER BY total_orders DESC;
