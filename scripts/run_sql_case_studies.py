#!/usr/bin/env python3
"""
scripts/run_sql_case_studies.py
Phase 1: Automated runner for the 5 SQL Business Analytics Case Studies.

Features:
- Runs natively on macOS using Python's standard library (sqlite3 + pandas/pyarrow)
- Also compatible with Apache Hive Beeline
- Executes all 5 executive business case studies
- Generates clean CSV exports for Power BI and analytical reports
- Prints beautifully formatted tabular outputs for presentations/interviews.
"""

import os
import sqlite3
import sys
import time
from pathlib import Path
import pandas as pd


def main():
    print("=" * 80)
    print("SQL BUSINESS ANALYTICS CASE STUDIES RUNNER")
    print("=" * 80)

    project_root = Path(__file__).resolve().parent.parent
    sample_csv = project_root / "data" / "staging" / "orders_sample.csv"
    reports_dir = project_root / "results" / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)

    if not sample_csv.exists():
        raise SystemExit(f"Error: {sample_csv} not found. Run scripts/preprocess_data.py first.")

    print(f"Loading logistics orders dataset into high-speed in-memory SQL engine...")
    df = pd.read_csv(sample_csv)
    print(f"Loaded {len(df):,} order records.\n")

    # Connect to in-memory SQLite (standard library, zero installation required)
    conn = sqlite3.connect(":memory:")
    df.to_sql("logistics_orders", conn, index=False, if_exists="replace")

    # =========================================================================
    # CASE STUDY 1: Courier Performance Quartiles & SLA Breach Risk
    # =========================================================================
    print(">>> EXECUTING CASE STUDY 1: Courier Performance Quartiles & SLA Risk")
    q1 = """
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
    ORDER BY city, efficiency_rank ASC;
    """
    res1 = pd.read_sql_query(q1, conn)
    res1.to_csv(reports_dir / "case_study_1_couriers.csv", index=False)
    print(res1.head(10).to_string(index=False))
    print(f"  -> Exported to: {reports_dir / 'case_study_1_couriers.csv'}\n")

    # =========================================================================
    # CASE STUDY 2: Peak Hour Dispatch Bottleneck Analysis
    # =========================================================================
    print(">>> EXECUTING CASE STUDY 2: Peak Hour Dispatch Bottleneck Analysis")
    q2 = """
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
            WHEN hour_of_day BETWEEN 0 AND 6 THEN 'Night / Off-Peak'
            ELSE 'Standard Day'
        END AS operational_window
    FROM HourlyTraffic
    ORDER BY city, hour_of_day ASC;
    """
    res2 = pd.read_sql_query(q2, conn)
    res2.to_csv(reports_dir / "case_study_2_peak_hours.csv", index=False)
    print(res2.head(10).to_string(index=False))
    print(f"  -> Exported to: {reports_dir / 'case_study_2_peak_hours.csv'}\n")

    # =========================================================================
    # CASE STUDY 3: First-Mile vs Last-Mile Delay Attribution
    # =========================================================================
    print(">>> EXECUTING CASE STUDY 3: First-Mile vs Last-Mile Delay Attribution")
    q3 = """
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
            WHEN AVG(pickup_duration_min) > AVG(delivery_duration_min) THEN 'First-Mile Bottleneck'
            ELSE 'Last-Mile Bottleneck'
        END AS primary_delay_driver
    FROM logistics_orders
    GROUP BY origin_city, destination_city
    HAVING COUNT(*) >= 15
    ORDER BY total_orders DESC;
    """
    res3 = pd.read_sql_query(q3, conn)
    res3.to_csv(reports_dir / "case_study_3_delay_attribution.csv", index=False)
    print(res3.head(10).to_string(index=False))
    print(f"  -> Exported to: {reports_dir / 'case_study_3_delay_attribution.csv'}\n")

    # =========================================================================
    # CASE STUDY 4: Inter-City Supply Chain Routing & Velocity
    # =========================================================================
    print(">>> EXECUTING CASE STUDY 4: Inter-City Supply Chain Routing & Velocity Matrix")
    # For distance in sqlite we use spherical approximation
    q4 = """
    SELECT 
        origin_city,
        destination_city,
        CASE WHEN is_intercity = 1 THEN 'Inter-City Transfer' ELSE 'Intra-City Local' END AS route_type,
        COUNT(*) AS shipment_volume,
        ROUND(AVG(total_transit_min) / 60.0, 2) AS avg_transit_hours,
        ROUND(AVG(ABS(delivery_lat - pickup_lat) * 111.0 + ABS(delivery_lng - pickup_lng) * 85.0), 1) AS approx_distance_km
    FROM logistics_orders
    GROUP BY origin_city, destination_city, is_intercity
    ORDER BY shipment_volume DESC
    LIMIT 15;
    """
    res4 = pd.read_sql_query(q4, conn)
    res4["effective_velocity_kmh"] = (res4["approx_distance_km"] / res4["avg_transit_hours"].clip(lower=0.1)).round(2)
    res4.to_csv(reports_dir / "case_study_4_routing_velocity.csv", index=False)
    print(res4.head(10).to_string(index=False))
    print(f"  -> Exported to: {reports_dir / 'case_study_4_routing_velocity.csv'}\n")

    # =========================================================================
    # CASE STUDY 5: Metropolitan Operations Scorecard (Composite Health Index)
    # =========================================================================
    print(">>> EXECUTING CASE STUDY 5: Metropolitan Operations Scorecard")
    q5 = """
    WITH CityBasics AS (
        SELECT 
            origin_city AS city,
            COUNT(*) AS total_volume,
            ROUND(SUM(is_late_pickup) * 100.0 / COUNT(*), 2) AS late_rate_pct,
            ROUND(AVG(pickup_duration_min), 2) AS avg_pickup_dur,
            ROUND(AVG(delivery_duration_min), 2) AS avg_delivery_dur,
            ROUND(SUM(CASE WHEN pickup_gps_dist_km IS NOT NULL THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS gps_coverage_pct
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
            ROUND(MAX(0, 40.0 - (late_rate_pct * 4.0)), 2) AS sla_score_40,
            ROUND(MAX(0, 30.0 * (120.0 / NULLIF(avg_pickup_dur, 0))), 2) AS speed_score_30,
            ROUND(30.0 * (gps_coverage_pct / 100.0), 2) AS telemetry_score_30
        FROM CityBasics
    )
    SELECT 
        city,
        total_volume,
        late_rate_pct,
        avg_pickup_dur,
        gps_coverage_pct,
        sla_score_40,
        speed_score_30,
        telemetry_score_30,
        ROUND(sla_score_40 + speed_score_30 + telemetry_score_30, 2) AS composite_health_index_100,
        DENSE_RANK() OVER (ORDER BY (sla_score_40 + speed_score_30 + telemetry_score_30) DESC) AS operational_rank
    FROM ScoredCities
    ORDER BY operational_rank ASC;
    """
    res5 = pd.read_sql_query(q5, conn)
    res5.to_csv(reports_dir / "case_study_5_city_scorecard.csv", index=False)
    print(res5.to_string(index=False))
    print(f"  -> Exported to: {reports_dir / 'case_study_5_city_scorecard.csv'}\n")

    conn.close()
    print("=" * 80)
    print("ALL 5 SQL CASE STUDIES EXECUTED SUCCESSFULLY!")
    print(f"Results exported to: {reports_dir}")
    print("=" * 80)


if __name__ == "__main__":
    main()
