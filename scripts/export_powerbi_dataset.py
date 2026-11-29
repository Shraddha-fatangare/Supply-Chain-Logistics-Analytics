#!/usr/bin/env python3
"""
scripts/export_powerbi_dataset.py
Phase 2: Kimball Star Schema Dimensional Model Exporter for Power BI & Business Intelligence.

Transforms flat integrated logistics records into relational fact & dimension tables:
- fact_shipments.csv: Transaction-grain fact table with operational metrics.
- dim_city.csv: Metropolitan hub dimension with tier and geographical classifications.
- dim_courier.csv: Courier fleet dimension with performance classifications.
- dim_date.csv: Calendar date dimension with day-of-week and seasonal attributes.
- dim_time_window.csv: 24-hour time window dimension with peak rush classifications.

Outputs saved in: data/powerbi/
"""

import os
from datetime import datetime
from pathlib import Path
import pandas as pd


def main():
    print("=" * 80)
    print("POWER BI KIMBALL STAR SCHEMA DATASET EXPORTER")
    print("=" * 80)

    project_root = Path(__file__).resolve().parent.parent
    sample_csv = project_root / "data" / "staging" / "orders_sample.csv"
    powerbi_dir = project_root / "data" / "powerbi"
    powerbi_dir.mkdir(parents=True, exist_ok=True)

    if not sample_csv.exists():
        raise SystemExit(f"Error: {sample_csv} not found.")

    print(f"Loading integrated orders from {sample_csv.name}...")
    df = pd.read_csv(sample_csv)
    print(f"Loaded {len(df):,} shipment records.\n")

    # -------------------------------------------------------------------------
    # 1. DIMENSION: dim_city
    # -------------------------------------------------------------------------
    all_cities = sorted(list(set(df["origin_city"].dropna().unique()).union(set(df["destination_city"].dropna().unique()))))
    city_metadata = {
        "Shanghai": {"tier": "Tier 1 Mega-City", "region": "East Coast (Yangtze Delta)", "hub_type": "Primary Coastal Mega-Hub"},
        "Hangzhou": {"tier": "Tier 1 E-Commerce Hub", "region": "East Coast (Zhejiang)", "hub_type": "Primary E-Commerce Sorting Center"},
        "Chongqing": {"tier": "Tier 1 Inland Mega-City", "region": "Southwest (Sichuan Basin)", "hub_type": "Regional Mountainous Distribution Hub"},
        "Yantai": {"tier": "Tier 2 Coastal City", "region": "North Coast (Shandong)", "hub_type": "Port Regional Feeder Hub"},
        "Jilin": {"tier": "Tier 2 Northern City", "region": "Northeast (Jilin Province)", "hub_type": "Cold-Chain Northern Outpost"}
    }
    dim_city_rows = []
    for idx, c in enumerate(all_cities, 1):
        meta = city_metadata.get(c, {"tier": "Standard", "region": "General", "hub_type": "Distribution Hub"})
        dim_city_rows.append({
            "city_id": idx,
            "city_name": c,
            "metropolitan_tier": meta["tier"],
            "geographic_region": meta["region"],
            "logistics_hub_classification": meta["hub_type"]
        })
    dim_city = pd.DataFrame(dim_city_rows)
    city_to_id = {row["city_name"]: row["city_id"] for row in dim_city_rows}
    dim_city.to_csv(powerbi_dir / "dim_city.csv", index=False)
    print(f"[✓] Created dim_city.csv ({len(dim_city)} cities)")

    # -------------------------------------------------------------------------
    # 2. DIMENSION: dim_courier
    # -------------------------------------------------------------------------
    courier_stats = df.groupby(["pickup_courier_id", "origin_city"]).agg(
        total_pickups=("order_id", "count"),
        avg_pickup_min=("pickup_duration_min", "mean"),
        late_pickups=("is_late_pickup", "sum")
    ).reset_index()
    courier_stats["late_pct"] = (courier_stats["late_pickups"] / courier_stats["total_pickups"] * 100.0).round(2)
    courier_stats["performance_tier"] = "Tier 2 - Reliable"
    courier_stats.loc[courier_stats["late_pct"] == 0, "performance_tier"] = "Tier 1 - Elite"
    courier_stats.loc[courier_stats["late_pct"] > 5.0, "performance_tier"] = "Tier 4 - SLA Risk"
    courier_stats.loc[(courier_stats["late_pct"] > 0) & (courier_stats["late_pct"] <= 5.0), "performance_tier"] = "Tier 3 - Coaching Needed"

    dim_courier = courier_stats.rename(columns={
        "pickup_courier_id": "courier_id",
        "origin_city": "base_city",
        "total_pickups": "historical_dispatches",
        "avg_pickup_min": "historical_avg_pickup_min"
    })
    dim_courier["city_id"] = dim_courier["base_city"].map(city_to_id)
    dim_courier.to_csv(powerbi_dir / "dim_courier.csv", index=False)
    print(f"[✓] Created dim_courier.csv ({len(dim_courier)} unique couriers)")

    # -------------------------------------------------------------------------
    # 3. DIMENSION: dim_date
    # -------------------------------------------------------------------------
    # Generate dates from May 1 to October 31
    date_range = pd.date_range("2023-05-01", "2023-10-31", freq="D")
    dim_date_rows = []
    for d in date_range:
        dim_date_rows.append({
            "date_key": int(d.strftime("%Y%m%d")),
            "full_date": d.strftime("%Y-%m-%d"),
            "month_number": d.month,
            "month_name": d.strftime("%B"),
            "day_of_month": d.day,
            "day_of_week": d.strftime("%A"),
            "day_of_week_num": d.weekday() + 1,
            "is_weekend": 1 if d.weekday() >= 5 else 0,
            "ds_code": int(f"{d.month}{d.day:02d}")
        })
    dim_date = pd.DataFrame(dim_date_rows)
    dim_date.to_csv(powerbi_dir / "dim_date.csv", index=False)
    ds_to_datekey = {row["ds_code"]: row["date_key"] for row in dim_date_rows}
    print(f"[✓] Created dim_date.csv ({len(dim_date)} operational days)")

    # -------------------------------------------------------------------------
    # 4. DIMENSION: dim_time_window
    # -------------------------------------------------------------------------
    dim_time_rows = []
    for h in range(24):
        if 11 <= h <= 13:
            window_type = "Lunch Peak Rush"
            is_peak = 1
        elif 17 <= h <= 19:
            window_type = "Dinner Peak Rush"
            is_peak = 1
        elif 0 <= h <= 6:
            window_type = "Overnight / Graveyard"
            is_peak = 0
        else:
            window_type = "Standard Business Hours"
            is_peak = 0

        dim_time_rows.append({
            "time_key": h,
            "hour_of_day": h,
            "hour_label": f"{h:02d}:00 - {h:02d}:59",
            "operational_window": window_type,
            "is_peak_rush": is_peak
        })
    dim_time = pd.DataFrame(dim_time_rows)
    dim_time.to_csv(powerbi_dir / "dim_time_window.csv", index=False)
    print(f"[✓] Created dim_time_window.csv (24 hourly segments)")

    # -------------------------------------------------------------------------
    # 5. FACT: fact_shipments
    # -------------------------------------------------------------------------
    fact = pd.DataFrame()
    fact["order_id"] = df["order_id"]
    fact["origin_city_id"] = df["origin_city"].map(city_to_id)
    fact["destination_city_id"] = df["destination_city"].map(city_to_id)
    fact["pickup_courier_id"] = df["pickup_courier_id"]
    fact["delivery_courier_id"] = df["delivery_courier_id"]
    
    # Map date key
    fact["pickup_date_key"] = df["pickup_ds"].map(ds_to_datekey).fillna(20230821).astype(int)
    
    # Map time key
    pickup_hours = pd.to_datetime(df["pickup_accept_time"], errors="coerce").dt.hour.fillna(12).astype(int)
    fact["pickup_time_key"] = pickup_hours
    
    # Measures
    fact["pickup_duration_min"] = df["pickup_duration_min"].round(2)
    fact["delivery_duration_min"] = df["delivery_duration_min"].round(2)
    fact["total_transit_hours"] = (df["total_transit_min"] / 60.0).round(2)
    fact["pickup_delay_min"] = df["pickup_delay_min"].round(2)
    fact["is_late_pickup"] = df["is_late_pickup"].astype(int)
    fact["is_intercity"] = df["is_intercity"].astype(int)
    fact["pickup_gps_dist_km"] = df["pickup_gps_dist_km"].round(3)
    fact["delivery_gps_dist_km"] = df["delivery_gps_dist_km"].round(3)

    fact.to_csv(powerbi_dir / "fact_shipments.csv", index=False)
    print(f"[✓] Created fact_shipments.csv ({len(fact):,} fact rows)")

    print("\n" + "=" * 80)
    print("KIMBALL STAR SCHEMA MODEL GENERATED SUCCESSFULLY!")
    print(f"Data location: {powerbi_dir.resolve()}")
    print("=" * 80)


if __name__ == "__main__":
    main()
