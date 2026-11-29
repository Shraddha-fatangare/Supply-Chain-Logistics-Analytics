#!/usr/bin/env python3
"""
scripts/preprocess_data.py
Phase 3B - 3E: End-to-end historical data cleaning, filtering, feature extraction, and order integration.

Stages:
1. Ingestion: Reads all raw Parquet files from data/raw/pickup and data/raw/delivery.
2. Cleaning & Type Normalization:
   - Validates required identifiers (order_id, courier_id, city).
   - Standardizes timestamp strings to '%Y-%m-%d %H:%M:%S' using 2023 reference year.
   - Converts coordinates and measures null values with explicit boolean flags.
3. Quality Filtering (with audit counters):
   - Excludes coordinates outside China bounding box (18°-54°N, 73°-135°E).
   - Excludes negative durations (chronological inversion).
   - Excludes extreme duration outliers (> 1,440 minutes / 24 hours).
4. Feature Extraction:
   - pickup_duration_min, delivery_duration_min
   - pickup_delay_min against scheduled time_window_end, is_late_pickup
   - Planned vs. observed GPS haversine distance (km)
5. Order-level Integration:
   - 1-to-1 inner join on order_id to map origin pickup to destination delivery.
   - Calculates total transit duration (pickup_time to delivery_time).
   - Computes is_intercity flag.
6. Persistence:
   - data/processed/pickup_clean.parquet
   - data/processed/delivery_clean.parquet
   - data/processed/orders_integrated.parquet
   - data/staging/orders_sample.parquet (for rapid testing)
   - data/staging/orders_sample.csv
   - results/reports/cleaning_report.json
"""

import glob
import json
import os
import sys
import time
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

LAT_MIN, LAT_MAX = 18.0, 54.0
LNG_MIN, LNG_MAX = 73.0, 135.0
MAX_DURATION_MINUTES = 1440.0  # 24 hours max plausible operation per single stage


def haversine_vectorized(lat1, lon1, lat2, lon2):
    """Calculate the great circle distance in kilometers between two sets of points."""
    phi1, phi2 = np.radians(lat1), np.radians(lat2)
    dphi = np.radians(lat2 - lat1)
    dlam = np.radians(lon2 - lon1)
    a = np.sin(dphi / 2.0)**2 + np.cos(phi1) * np.cos(phi2) * np.sin(dlam / 2.0)**2
    c = 2 * np.arctan2(np.sqrt(a), np.sqrt(1 - a))
    return 6371.0 * c


def process_pickup(files):
    print("\n--- Processing Pickup Records ---")
    dfs = []
    for f in files:
        print(f"  Reading {os.path.basename(f)}...")
        table = pq.read_table(f)
        dfs.append(table.to_pandas())
        
    df = pd.concat(dfs, ignore_index=True)
    initial_rows = len(df)
    print(f"Total raw pickup rows loaded: {initial_rows:,}")
    
    audit = {
        "initial_rows": initial_rows,
        "exclusions": {}
    }
    
    # 1. Type normalization & basic null check
    df["order_id"] = df["order_id"].astype("int64")
    df["courier_id"] = df["courier_id"].astype("int64")
    df["city"] = df["city"].astype(str).str.strip()
    df["region_id"] = df["region_id"].astype("int64")
    df["ds"] = df["ds"].astype("int64")
    
    # 2. Timestamp parsing
    print("  Parsing pickup timestamps...")
    t_accept = pd.to_datetime("2023-" + df["accept_time"].astype(str), format="%Y-%m-%d %H:%M:%S", errors="coerce")
    t_pickup = pd.to_datetime("2023-" + df["pickup_time"].astype(str), format="%Y-%m-%d %H:%M:%S", errors="coerce")
    t_win_end = pd.to_datetime("2023-" + df["time_window_end"].astype(str), format="%Y-%m-%d %H:%M:%S", errors="coerce")
    t_win_start = pd.to_datetime("2023-" + df["time_window_start"].astype(str), format="%Y-%m-%d %H:%M:%S", errors="coerce")
    
    unparseable_time = t_accept.isna() | t_pickup.isna()
    audit["exclusions"]["unparseable_timestamp"] = int(unparseable_time.sum())
    df = df[~unparseable_time].copy()
    t_accept = t_accept[~unparseable_time]
    t_pickup = t_pickup[~unparseable_time]
    t_win_end = t_win_end[~unparseable_time]
    t_win_start = t_win_start[~unparseable_time]
    
    # Standardize time columns to ISO string
    df["accept_time"] = t_accept.dt.strftime("%Y-%m-%d %H:%M:%S")
    df["pickup_time"] = t_pickup.dt.strftime("%Y-%m-%d %H:%M:%S")
    df["time_window_start"] = t_win_start.dt.strftime("%Y-%m-%d %H:%M:%S")
    df["time_window_end"] = t_win_end.dt.strftime("%Y-%m-%d %H:%M:%S")
    
    # 3. Coordinate validation
    coord_valid = (
        (df["lat"] >= LAT_MIN) & (df["lat"] <= LAT_MAX) &
        (df["lng"] >= LNG_MIN) & (df["lng"] <= LNG_MAX)
    )
    audit["exclusions"]["invalid_coordinates"] = int((~coord_valid).sum())
    df = df[coord_valid].copy()
    t_accept = t_accept[coord_valid]
    t_pickup = t_pickup[coord_valid]
    t_win_end = t_win_end[coord_valid]
    
    # 4. Feature engineering: Durations and Delays
    pickup_dur = (t_pickup - t_accept).dt.total_seconds() / 60.0
    df["pickup_duration_min"] = np.round(pickup_dur, 2)
    
    pickup_delay = (t_pickup - t_win_end).dt.total_seconds() / 60.0
    df["pickup_delay_min"] = np.round(pickup_delay, 2)
    df["is_late_pickup"] = (df["pickup_delay_min"] > 0).astype("int8")
    
    # Chronological and realistic duration filtering
    neg_duration = df["pickup_duration_min"] < 0
    extreme_duration = df["pickup_duration_min"] > MAX_DURATION_MINUTES
    audit["exclusions"]["negative_duration"] = int(neg_duration.sum())
    audit["exclusions"]["extreme_duration_over_24h"] = int(extreme_duration.sum())
    
    valid_duration = (~neg_duration) & (~extreme_duration)
    df = df[valid_duration].copy()
    
    # 5. GPS distance feature
    has_gps = df["pickup_gps_lat"].notna() & df["pickup_gps_lng"].notna()
    df["has_pickup_gps"] = has_gps.astype("int8")
    df["pickup_gps_dist_km"] = np.nan
    if has_gps.any():
        dists = haversine_vectorized(
            df.loc[has_gps, "lat"].values,
            df.loc[has_gps, "lng"].values,
            df.loc[has_gps, "pickup_gps_lat"].values,
            df.loc[has_gps, "pickup_gps_lng"].values,
        )
        df.loc[has_gps, "pickup_gps_dist_km"] = np.round(dists, 3)
        
    audit["final_clean_rows"] = len(df)
    audit["retention_pct"] = round(len(df) / initial_rows * 100, 2)
    print(f"Clean pickup records: {len(df):,} ({audit['retention_pct']}% retained)")
    return df, audit


def process_delivery(files):
    print("\n--- Processing Delivery Records ---")
    dfs = []
    for f in files:
        print(f"  Reading {os.path.basename(f)}...")
        table = pq.read_table(f)
        dfs.append(table.to_pandas())
        
    df = pd.concat(dfs, ignore_index=True)
    initial_rows = len(df)
    print(f"Total raw delivery rows loaded: {initial_rows:,}")
    
    audit = {
        "initial_rows": initial_rows,
        "exclusions": {}
    }
    
    # 1. Type normalization
    df["order_id"] = df["order_id"].astype("int64")
    df["courier_id"] = df["courier_id"].astype("int64")
    df["city"] = df["city"].astype(str).str.strip()
    df["region_id"] = df["region_id"].astype("int64")
    df["ds"] = df["ds"].astype("int64")
    
    # 2. Timestamp parsing
    print("  Parsing delivery timestamps...")
    t_accept = pd.to_datetime("2023-" + df["accept_time"].astype(str), format="%Y-%m-%d %H:%M:%S", errors="coerce")
    t_delivery = pd.to_datetime("2023-" + df["delivery_time"].astype(str), format="%Y-%m-%d %H:%M:%S", errors="coerce")
    
    unparseable_time = t_accept.isna() | t_delivery.isna()
    audit["exclusions"]["unparseable_timestamp"] = int(unparseable_time.sum())
    df = df[~unparseable_time].copy()
    t_accept = t_accept[~unparseable_time]
    t_delivery = t_delivery[~unparseable_time]
    
    df["accept_time"] = t_accept.dt.strftime("%Y-%m-%d %H:%M:%S")
    df["delivery_time"] = t_delivery.dt.strftime("%Y-%m-%d %H:%M:%S")
    
    # 3. Coordinate validation
    coord_valid = (
        (df["lat"] >= LAT_MIN) & (df["lat"] <= LAT_MAX) &
        (df["lng"] >= LNG_MIN) & (df["lng"] <= LNG_MAX)
    )
    audit["exclusions"]["invalid_coordinates"] = int((~coord_valid).sum())
    df = df[coord_valid].copy()
    t_accept = t_accept[coord_valid]
    t_delivery = t_delivery[coord_valid]
    
    # 4. Feature engineering: Delivery duration
    delivery_dur = (t_delivery - t_accept).dt.total_seconds() / 60.0
    df["delivery_duration_min"] = np.round(delivery_dur, 2)
    
    neg_duration = df["delivery_duration_min"] < 0
    extreme_duration = df["delivery_duration_min"] > MAX_DURATION_MINUTES
    audit["exclusions"]["negative_duration"] = int(neg_duration.sum())
    audit["exclusions"]["extreme_duration_over_24h"] = int(extreme_duration.sum())
    
    valid_duration = (~neg_duration) & (~extreme_duration)
    df = df[valid_duration].copy()
    
    # 5. GPS distance feature
    has_gps = df["delivery_gps_lat"].notna() & df["delivery_gps_lng"].notna()
    df["has_delivery_gps"] = has_gps.astype("int8")
    df["delivery_gps_dist_km"] = np.nan
    if has_gps.any():
        dists = haversine_vectorized(
            df.loc[has_gps, "lat"].values,
            df.loc[has_gps, "lng"].values,
            df.loc[has_gps, "delivery_gps_lat"].values,
            df.loc[has_gps, "delivery_gps_lng"].values,
        )
        df.loc[has_gps, "delivery_gps_dist_km"] = np.round(dists, 3)
        
    audit["final_clean_rows"] = len(df)
    audit["retention_pct"] = round(len(df) / initial_rows * 100, 2)
    print(f"Clean delivery records: {len(df):,} ({audit['retention_pct']}% retained)")
    return df, audit


def integrate_orders(df_pickup, df_delivery):
    print("\n--- Integrating Orders (1-to-1 Order Lifecycle) ---")
    
    p_cols = [
        "order_id", "region_id", "city", "courier_id",
        "accept_time", "pickup_time", "time_window_start", "time_window_end",
        "lat", "lng", "pickup_duration_min", "pickup_delay_min",
        "is_late_pickup", "pickup_gps_dist_km", "ds"
    ]
    p_sub = df_pickup[p_cols].rename(columns={
        "region_id": "pickup_region_id",
        "city": "origin_city",
        "courier_id": "pickup_courier_id",
        "accept_time": "pickup_accept_time",
        "lat": "pickup_lat",
        "lng": "pickup_lng",
        "ds": "pickup_ds"
    })
    
    d_cols = [
        "order_id", "region_id", "city", "courier_id",
        "accept_time", "delivery_time", "lat", "lng",
        "delivery_duration_min", "delivery_gps_dist_km", "ds"
    ]
    d_sub = df_delivery[d_cols].rename(columns={
        "region_id": "delivery_region_id",
        "city": "destination_city",
        "courier_id": "delivery_courier_id",
        "accept_time": "delivery_accept_time",
        "lat": "delivery_lat",
        "lng": "delivery_lng",
        "ds": "delivery_ds"
    })
    
    print("  Joining clean pickup and delivery on order_id...")
    integrated = pd.merge(p_sub, d_sub, on="order_id", how="inner")
    
    # Feature engineering: Transit duration & intercity classification
    t_pickup = pd.to_datetime(integrated["pickup_time"], format="%Y-%m-%d %H:%M:%S")
    t_deliv = pd.to_datetime(integrated["delivery_time"], format="%Y-%m-%d %H:%M:%S")
    transit_dur = (t_deliv - t_pickup).dt.total_seconds() / 60.0
    integrated["total_transit_min"] = np.round(transit_dur, 2)
    integrated["is_intercity"] = (integrated["origin_city"] != integrated["destination_city"]).astype("int8")
    
    print(f"Total integrated order lifecycles: {len(integrated):,}")
    print(f"Inter-city orders: {int(integrated['is_intercity'].sum()):,} ({integrated['is_intercity'].mean()*100:.2f}%)")
    
    return integrated


def main():
    start_time = time.time()
    project_root = Path(__file__).resolve().parent.parent
    raw_dir = project_root / "data" / "raw"
    processed_dir = project_root / "data" / "processed"
    staging_dir = project_root / "data" / "staging"
    reports_dir = project_root / "results" / "reports"
    
    processed_dir.mkdir(parents=True, exist_ok=True)
    staging_dir.mkdir(parents=True, exist_ok=True)
    reports_dir.mkdir(parents=True, exist_ok=True)
    
    print("=" * 80)
    print("LOGISTICS DATA PREPROCESSING PIPELINE — PHASES 3B to 3E")
    print("=" * 80)
    
    pickup_files = sorted(glob.glob(str(raw_dir / "pickup" / "*.parquet")))
    delivery_files = sorted(glob.glob(str(raw_dir / "delivery" / "*.parquet")))
    
    if not pickup_files or not delivery_files:
        raise SystemExit("Error: Raw Parquet files not found in data/raw.")
        
    df_pickup, audit_pickup = process_pickup(pickup_files)
    df_delivery, audit_delivery = process_delivery(delivery_files)
    df_integrated = integrate_orders(df_pickup, df_delivery)
    
    print("\n--- Writing Processed Parquet Datasets ---")
    
    # 1. Pickup clean
    p_path = processed_dir / "pickup_clean.parquet"
    print(f"  Saving {p_path.name}...")
    table_p = pa.Table.from_pandas(df_pickup, preserve_index=False)
    pq.write_table(table_p, p_path, compression="snappy")
    
    # 2. Delivery clean
    d_path = processed_dir / "delivery_clean.parquet"
    print(f"  Saving {d_path.name}...")
    table_d = pa.Table.from_pandas(df_delivery, preserve_index=False)
    pq.write_table(table_d, d_path, compression="snappy")
    
    # 3. Integrated Orders
    i_path = processed_dir / "orders_integrated.parquet"
    print(f"  Saving {i_path.name}...")
    table_i = pa.Table.from_pandas(df_integrated, preserve_index=False)
    pq.write_table(table_i, i_path, compression="snappy")
    
    # 4. Fast-test fixtures in data/staging (10,000 rows sample)
    s_parquet = staging_dir / "orders_sample.parquet"
    s_csv = staging_dir / "orders_sample.csv"
    print(f"  Writing staging sample fixture (10,000 rows)...")
    sample_df = df_integrated.sample(n=min(10000, len(df_integrated)), random_state=42)
    sample_df.to_parquet(s_parquet, index=False)
    sample_df.to_csv(s_csv, index=False)
    
    # 5. Cleaning Report JSON
    cleaning_report = {
        "execution_timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "duration_seconds": round(time.time() - start_time, 2),
        "pickup_audit": audit_pickup,
        "delivery_audit": audit_delivery,
        "integrated_audit": {
            "matched_orders": len(df_integrated),
            "intercity_orders": int(df_integrated["is_intercity"].sum()),
            "intracity_orders": int(len(df_integrated) - df_integrated["is_intercity"].sum()),
            "avg_pickup_duration_min": round(float(df_integrated["pickup_duration_min"].mean()), 2),
            "avg_delivery_duration_min": round(float(df_integrated["delivery_duration_min"].mean()), 2),
            "late_pickup_rate_pct": round(float(df_integrated["is_late_pickup"].mean() * 100), 2)
        },
        "outputs": {
            "pickup_clean": str(p_path),
            "delivery_clean": str(d_path),
            "orders_integrated": str(i_path),
            "staging_sample_parquet": str(s_parquet),
            "staging_sample_csv": str(s_csv)
        }
    }
    
    report_file = reports_dir / "cleaning_report.json"
    with open(report_file, "w", encoding="utf-8") as f:
        json.dump(cleaning_report, f, indent=2)
        
    print(f"\nCleaning report saved to: {report_file}")
    print(f"Preprocessing completed successfully in {time.time() - start_time:.2f} seconds.")


if __name__ == "__main__":
    main()
