-- ====================================================================
-- Supply Chain & Logistics Analytics — SQL Business Case Studies
-- Platform: Apache Hive / Standard ANSI SQL Compatible
-- Database: supply_chain
-- Table: logistics_orders
-- Target Roles: Data Analyst, BI Developer, Product Operations
-- ====================================================================

USE supply_chain;

-- ====================================================================
-- CASE STUDY 1: Courier Performance Quartiles & SLA Breach Risk
-- Business Problem:
-- Operations leadership needs to identify which couriers consistently
-- breach pickup/delivery SLA windows and tier drivers into performance quartiles.
-- Techniques: CTEs, Window Functions (DENSE_RANK, NTILE, PERCENT_RANK)
-- ====================================================================

WITH CourierMetrics AS (
    SELECT 
        pickup_courier_id AS courier_id,
        origin_city AS city,
        COUNT(*) AS total_dispatches,
        ROUND(AVG(pickup_duration_min), 2) AS avg_pickup_min,
        SUM(is_late_pickup) AS total_late_pickups,
        ROUND(SUM(is_late_pickup) * 100.0 / COUNT(*), 2) AS late_pickup_pct,
        ROUND(AVG(pickup_delay_min), 2) AS avg_delay_minutes
    FROM logistics_orders
    GROUP BY pickup_courier_id, origin_city
    HAVING COUNT(*) >= 5
),
TieredCouriers AS (
    SELECT 
        courier_id,
        city,
        total_dispatches,
        avg_pickup_min,
        total_late_pickups,
        late_pickup_pct,
        avg_delay_minutes,
        DENSE_RANK() OVER (PARTITION BY city ORDER BY late_pickup_pct ASC, total_dispatches DESC) AS efficiency_rank,
        NTILE(4) OVER (PARTITION BY city ORDER BY late_pickup_pct ASC) AS performance_quartile
    FROM CourierMetrics
)
SELECT 
    courier_id,
    city,
    total_dispatches,
    avg_pickup_min,
    total_late_pickups,
    late_pickup_pct,
    avg_delay_minutes,
    efficiency_rank,
    CASE 
        WHEN performance_quartile = 1 THEN 'Tier 1 - Elite (Top 25%)'
        WHEN performance_quartile = 2 THEN 'Tier 2 - Reliable'
        WHEN performance_quartile = 3 THEN 'Tier 3 - Needs Coaching'
        ELSE 'Tier 4 - High SLA Risk'
    END AS performance_tier
FROM TieredCouriers
ORDER BY city, efficiency_rank ASC
LIMIT 30;


-- ====================================================================
-- CASE STUDY 2: Peak Hour Dispatch Bottleneck Analysis
-- Business Problem:
-- The dispatch routing team suspects delivery drops occur during peak meal
-- hours (11:00-13:00 and 17:00-19:00). Quantify SLA failure rates by hour.
-- Techniques: String parsing, Substring extraction, Conditional Aggregation
-- ====================================================================

WITH HourlyTraffic AS (
    SELECT 
        origin_city AS city,
        CAST(SUBSTR(pickup_accept_time, 12, 2) AS INT) AS hour_of_day,
        COUNT(*) AS hourly_order_volume,
        SUM(is_late_pickup) AS late_orders,
        ROUND(AVG(pickup_duration_min), 2) AS avg_pickup_duration_min,
        ROUND(AVG(delivery_duration_min), 2) AS avg_delivery_duration_min
    FROM logistics_orders
    WHERE pickup_accept_time IS NOT NULL
    GROUP BY origin_city, CAST(SUBSTR(pickup_accept_time, 12, 2) AS INT)
)
SELECT 
    city,
    hour_of_day,
    hourly_order_volume,
    late_orders,
    ROUND(late_orders * 100.0 / hourly_order_volume, 2) AS hourly_late_pct,
    avg_pickup_duration_min,
    avg_delivery_duration_min,
    CASE 
        WHEN hour_of_day BETWEEN 11 AND 13 THEN 'Lunch Rush'
        WHEN hour_of_day BETWEEN 17 AND 19 THEN 'Dinner Rush'
        WHEN hour_of_day BETWEEN 0 AND 6 THEN 'Graveyard / Night'
        ELSE 'Standard Operations'
    END AS operational_window
FROM HourlyTraffic
ORDER BY city, hour_of_day ASC;


-- ====================================================================
-- CASE STUDY 3: First-Mile vs Last-Mile Delay Attribution
-- Business Problem:
-- Where does the customer lose the most time? Is package delay driven by
-- slow merchant first-mile pickup or last-mile courier drop-off?
-- Techniques: Ratio analysis, Variance comparison, Segment classification
-- ====================================================================

SELECT 
    origin_city,
    destination_city,
    COUNT(*) AS total_orders,
    ROUND(AVG(pickup_duration_min), 2) AS avg_first_mile_pickup_min,
    ROUND(AVG(delivery_duration_min), 2) AS avg_last_mile_delivery_min,
    ROUND(AVG(total_transit_min) / 60.0, 2) AS avg_total_transit_hours,
    ROUND(AVG(pickup_duration_min) * 100.0 / AVG(pickup_duration_min + delivery_duration_min), 2) AS first_mile_time_share_pct,
    ROUND(AVG(delivery_duration_min) * 100.0 / AVG(pickup_duration_min + delivery_duration_min), 2) AS last_mile_time_share_pct,
    CASE 
        WHEN AVG(pickup_duration_min) > AVG(delivery_duration_min) THEN 'First-Mile Bottleneck (Merchant Pickup)'
        ELSE 'Last-Mile Bottleneck (Customer Drop-off)'
    END AS primary_delay_driver
FROM logistics_orders
GROUP BY origin_city, destination_city
HAVING COUNT(*) >= 20
ORDER BY total_orders DESC;


-- ====================================================================
-- CASE STUDY 4: Inter-City Supply Chain Routing & Velocity Matrix
-- Business Problem:
-- Measure linehaul velocity (km/h) and hub transit efficiency between
-- origin distribution centers and destination fulfillment stations.
-- Techniques: Haversine distance, Velocity metrics, Ratio modeling
-- ====================================================================

WITH RoutingDistances AS (
    SELECT 
        origin_city,
        destination_city,
        is_intercity,
        COUNT(*) AS shipment_volume,
        ROUND(AVG(total_transit_min) / 60.0, 2) AS avg_transit_hours,
        -- Approximate regional hub-to-hub great circle distances in kilometers
        ROUND(AVG(
            6371.0 * 2 * ATAN2(
                SQRT(
                    SIN(RADIANS(delivery_lat - pickup_lat) / 2.0) * SIN(RADIANS(delivery_lat - pickup_lat) / 2.0) +
                    COS(RADIANS(pickup_lat)) * COS(RADIANS(delivery_lat)) *
                    SIN(RADIANS(delivery_lng - pickup_lng) / 2.0) * SIN(RADIANS(delivery_lng - pickup_lng) / 2.0)
                ),
                SQRT(1 - (
                    SIN(RADIANS(delivery_lat - pickup_lat) / 2.0) * SIN(RADIANS(delivery_lat - pickup_lat) / 2.0) +
                    COS(RADIANS(pickup_lat)) * COS(RADIANS(delivery_lat)) *
                    SIN(RADIANS(delivery_lng - pickup_lng) / 2.0) * SIN(RADIANS(delivery_lng - pickup_lng) / 2.0)
                ))
            )
        ), 2) AS avg_direct_distance_km
    FROM logistics_orders
    WHERE pickup_lat IS NOT NULL AND delivery_lat IS NOT NULL
    GROUP BY origin_city, destination_city, is_intercity
)
SELECT 
    origin_city,
    destination_city,
    CASE WHEN is_intercity = 1 THEN 'Inter-City Transfer' ELSE 'Intra-City Local' END AS route_type,
    shipment_volume,
    avg_direct_distance_km,
    avg_transit_hours,
    ROUND(avg_direct_distance_km / NULLIF(avg_transit_hours, 0), 2) AS effective_velocity_kmh
FROM RoutingDistances
ORDER BY shipment_volume DESC;


-- ====================================================================
-- CASE STUDY 5: Metropolitan Operations Scorecard (Composite Health Index)
-- Business Problem:
-- C-level quarterly scorecard ranking city performance on a 100-point index:
-- 40 pts for on-time pickup, 30 pts for low courier duration, 30 pts for GPS accuracy.
-- Techniques: Normalization, Weighted Scoring Model, Ranking
-- ====================================================================

WITH CityBasics AS (
    SELECT 
        origin_city AS city,
        COUNT(*) AS total_volume,
        ROUND(SUM(is_late_pickup) * 100.0 / COUNT(*), 2) AS late_rate_pct,
        ROUND(AVG(pickup_duration_min), 2) AS avg_pickup_dur,
        ROUND(AVG(delivery_duration_min), 2) AS avg_delivery_dur,
        ROUND(SUM(CASE WHEN pickup_gps_dist_km IS NOT NULL THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS gps_coverage_pct,
        ROUND(AVG(COALESCE(pickup_gps_dist_km, 0)), 3) AS avg_gps_drift_km
    FROM logistics_orders
    GROUP BY origin_city
),
ScoredCities AS (
    SELECT 
        city,
        total_volume,
        late_rate_pct,
        avg_pickup_dur,
        avg_delivery_dur,
        gps_coverage_pct,
        avg_gps_drift_km,
        -- SLA score: Max 40 points (100% on-time = 40 pts, loses points for late rate)
        ROUND(GREATEST(0, 40.0 - (late_rate_pct * 4.0)), 2) AS sla_score_40,
        -- Speed score: Max 30 points (benchmark 120 mins)
        ROUND(GREATEST(0, 30.0 * (120.0 / NULLIF(avg_pickup_dur, 0))), 2) AS speed_score_30,
        -- GPS Telemetry score: Max 30 points
        ROUND(30.0 * (gps_coverage_pct / 100.0), 2) AS telemetry_score_30
    FROM CityBasics
)
SELECT 
    city,
    total_volume,
    late_rate_pct,
    avg_pickup_dur,
    avg_delivery_dur,
    gps_coverage_pct,
    sla_score_40,
    speed_score_30,
    telemetry_score_30,
    ROUND(sla_score_40 + speed_score_30 + telemetry_score_30, 2) AS composite_health_index_100,
    DENSE_RANK() OVER (ORDER BY (sla_score_40 + speed_score_30 + telemetry_score_30) DESC) AS operational_rank
FROM ScoredCities
ORDER BY operational_rank ASC;
