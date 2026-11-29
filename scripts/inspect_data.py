#!/usr/bin/env python3
"""
scripts/inspect_data.py
Phase 3A: Comprehensive inspection of raw pickup and delivery logistics datasets.

Measures:
- File sizes, row counts, column counts, data types.
- Missing values and null percentages per column.
- ID uniqueness and duplicate detection.
- Unique cities, couriers, and regions.
- Coordinate validity ranges (China bounding box: 18°-54°N, 73°-135°E).
- Timestamp format parsing success and failure rates.
- Cross-dataset order_id overlap between pickup and delivery.

Outputs:
- Formatted console audit.
- results/reports/inspection_report.json
"""

import glob
import json
import os
import sys
from datetime import datetime
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

# China bounding box for GPS sanity
LAT_MIN, LAT_MAX = 18.0, 54.0
LNG_MIN, LNG_MAX = 73.0, 135.0


def parse_timestamp_sample(series, sample_size=10000):
    sample = series.dropna().head(sample_size).astype(str)
    if sample.empty:
        return {"sample_tested": 0, "success_rate": 0.0, "format": "none"}
    
    # We prefix a benchmark year '2023-' to avoid Python 3.13 deprecation warnings
    success_count = 0
    for val in sample:
        try:
            val_clean = val.strip()
            # Expecting format 'MM-DD HH:MM:SS'
            datetime.strptime(f"2023-{val_clean}", "%Y-%m-%d %H:%M:%S")
            success_count += 1
        except Exception:
            pass
    return {
        "sample_tested": len(sample),
        "valid_count": success_count,
        "success_rate": round(success_count / len(sample) * 100, 2),
        "format": "%m-%d %H:%M:%S"
    }


def inspect_file(file_path, category):
    pf = pq.ParquetFile(file_path)
    meta = pf.metadata
    schema = pf.schema_arrow
    file_size_mb = os.path.getsize(file_path) / (1024 * 1024)
    num_rows = meta.num_rows
    
    # Read entire file or sample if needed; pyarrow efficiently reads columns
    table = pf.read()
    df = table.to_pandas()
    
    col_stats = {}
    for col in df.columns:
        null_count = int(df[col].isna().sum())
        null_pct = round(null_count / num_rows * 100, 2)
        dtype = str(df[col].dtype)
        
        stat = {
            "dtype": dtype,
            "null_count": null_count,
            "null_pct": null_pct,
        }
        
        if "lat" in col:
            valid_lat = df[col].dropna()
            stat["min"] = float(valid_lat.min()) if not valid_lat.empty else None
            stat["max"] = float(valid_lat.max()) if not valid_lat.empty else None
            stat["in_bounds_pct"] = round(float(((valid_lat >= LAT_MIN) & (valid_lat <= LAT_MAX)).mean() * 100), 2) if not valid_lat.empty else 0.0
        elif "lng" in col:
            valid_lng = df[col].dropna()
            stat["min"] = float(valid_lng.min()) if not valid_lng.empty else None
            stat["max"] = float(valid_lng.max()) if not valid_lng.empty else None
            stat["in_bounds_pct"] = round(float(((valid_lng >= LNG_MIN) & (valid_lng <= LNG_MAX)).mean() * 100), 2) if not valid_lng.empty else 0.0
        elif "time" in col and dtype == "object":
            stat["timestamp_check"] = parse_timestamp_sample(df[col])
            
        col_stats[col] = stat

    unique_orders = int(df["order_id"].nunique())
    unique_couriers = int(df["courier_id"].nunique()) if "courier_id" in df else 0
    unique_cities = df["city"].unique().tolist() if "city" in df else []
    
    return {
        "file_name": os.path.basename(file_path),
        "category": category,
        "size_mb": round(file_size_mb, 2),
        "rows": num_rows,
        "cols": len(df.columns),
        "unique_orders": unique_orders,
        "duplicate_order_ids": num_rows - unique_orders,
        "unique_couriers": unique_couriers,
        "cities": unique_cities,
        "column_stats": col_stats
    }


def main():
    project_root = Path(__file__).resolve().parent.parent
    raw_dir = project_root / "data" / "raw"
    reports_dir = project_root / "results" / "reports"
    reports_dir.mkdir(parents=True, exist_ok=True)
    
    print("=" * 80)
    print("LOGISTICS BIG DATA INSPECTION SUITE — PHASE 3A")
    print("=" * 80)
    
    categories = ["pickup", "delivery"]
    report_data = {
        "inspection_timestamp": datetime.now().isoformat(),
        "categories": {},
        "cross_dataset_overlap": {}
    }
    
    all_order_ids = {"pickup": set(), "delivery": set()}
    total_rows = {"pickup": 0, "delivery": 0}
    total_size_mb = {"pickup": 0.0, "delivery": 0.0}

    for cat in categories:
        cat_dir = raw_dir / cat
        files = sorted(glob.glob(str(cat_dir / "*.parquet")))
        if not files:
            print(f"Warning: No files found in {cat_dir}")
            continue
            
        print(f"\n>>> Category: {cat.upper()} ({len(files)} files)")
        report_data["categories"][cat] = []
        
        for f in files:
            file_report = inspect_file(f, cat)
            report_data["categories"][cat].append(file_report)
            
            # Read IDs for cross-dataset check
            t_ids = pq.read_table(f, columns=["order_id"]).column("order_id").to_pylist()
            all_order_ids[cat].update(t_ids)
            total_rows[cat] += file_report["rows"]
            total_size_mb[cat] += file_report["size_mb"]
            
            print(f"  • {file_report['file_name']:<50} | {file_report['size_mb']:>7.2f} MB | {file_report['rows']:>10,} rows | Unique Orders: {file_report['unique_orders']:>10,} (Dupes: {file_report['duplicate_order_ids']})")

    # Cross-dataset overlap calculation
    overlap_ids = all_order_ids["pickup"].intersection(all_order_ids["delivery"])
    pickup_only = len(all_order_ids["pickup"] - all_order_ids["delivery"])
    delivery_only = len(all_order_ids["delivery"] - all_order_ids["pickup"])
    
    report_data["cross_dataset_overlap"] = {
        "total_unique_pickup_orders": len(all_order_ids["pickup"]),
        "total_unique_delivery_orders": len(all_order_ids["delivery"]),
        "matched_orders": len(overlap_ids),
        "overlap_pct_of_delivery": round(len(overlap_ids) / max(len(all_order_ids["delivery"]), 1) * 100, 2),
        "overlap_pct_of_pickup": round(len(overlap_ids) / max(len(all_order_ids["pickup"]), 1) * 100, 2),
        "pickup_only_orders": pickup_only,
        "delivery_only_orders": delivery_only
    }
    
    print("\n" + "=" * 80)
    print("CROSS-DATASET RELATIONSHIP & TOPOLOGY SUMMARY")
    print("=" * 80)
    print(f"Total Unique Pickup Orders   : {len(all_order_ids['pickup']):,}")
    print(f"Total Unique Delivery Orders : {len(all_order_ids['delivery']):,}")
    print(f"Matched Orders (both stages) : {len(overlap_ids):,} ({report_data['cross_dataset_overlap']['overlap_pct_of_delivery']}% of delivery)")
    print(f"Pickup-only (first-mile only): {pickup_only:,}")
    print(f"Delivery-only (no pickup rec): {delivery_only:,}")
    
    output_path = reports_dir / "inspection_report.json"
    with open(output_path, "w", encoding="utf-8") as f:
        json.dump(report_data, f, indent=2)
        
    print(f"\nFull structured inspection saved to: {output_path}")
    print("Inspection complete.")


if __name__ == "__main__":
    main()
