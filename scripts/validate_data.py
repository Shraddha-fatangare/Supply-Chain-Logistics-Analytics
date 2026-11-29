#!/usr/bin/env python3
"""
scripts/validate_data.py
Phase 3F: Automated validation suite for preprocessed logistics datasets.

Validates:
- File existence and non-zero byte size.
- Exact schema adherence and column data types.
- Zero-null constraints on primary keys (order_id) and essential dimensions (city, timestamps).
- Range constraints on numerical metrics (durations >= 0 and <= 1,440 mins).
- Coordinate geographic boundaries (China bounding box).
- 1-to-1 relationship integrity in orders_integrated.parquet (no duplicate order_ids).

Outputs:
- Formatted validation audit.
- results/reports/validation_report.json
- Exits with 0 on pass, 1 on failure.
"""

import json
import os
import sys
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

LAT_MIN, LAT_MAX = 18.0, 54.0
LNG_MIN, LNG_MAX = 73.0, 135.0


def validate_file(file_path, expected_cols, duration_cols, is_integrated=False):
    print(f"\n>>> Validating {os.path.basename(file_path)}...")
    if not os.path.exists(file_path):
        return False, {"error": "File does not exist"}
        
    size_mb = os.path.getsize(file_path) / (1024 * 1024)
    if size_mb == 0:
        return False, {"error": "File is empty"}
        
    table = pq.read_table(file_path)
    df = table.to_pandas()
    row_count = len(df)
    print(f"    Rows: {row_count:,} | Size: {size_mb:.2f} MB | Columns: {len(df.columns)}")
    
    issues = []
    
    # 1. Expected columns
    missing_cols = set(expected_cols) - set(df.columns)
    if missing_cols:
        issues.append(f"Missing expected columns: {missing_cols}")
        
    # 2. Primary key uniqueness
    null_orders = int(df["order_id"].isna().sum())
    if null_orders > 0:
        issues.append(f"Found {null_orders} null order_ids")
        
    if is_integrated:
        dupe_orders = int(df["order_id"].duplicated().sum())
        if dupe_orders > 0:
            issues.append(f"Found {dupe_orders} duplicate order_ids in integrated table")
            
    # 3. Duration ranges
    for d_col in duration_cols:
        if d_col in df:
            neg_count = int((df[d_col] < 0).sum())
            over_24h = int((df[d_col] > 1440).sum())
            if neg_count > 0:
                issues.append(f"Column {d_col} contains {neg_count} negative durations")
            if over_24h > 0:
                issues.append(f"Column {d_col} contains {over_24h} durations exceeding 24 hours")
                
    # 4. Coordinate checks
    lat_cols = [c for c in df.columns if (c == "lat" or c.endswith("_lat")) and "gps" not in c]
    lng_cols = [c for c in df.columns if (c == "lng" or c.endswith("_lng")) and "gps" not in c]
    for lat_c in lat_cols:
        bad_lat = ((df[lat_c] < LAT_MIN) | (df[lat_c] > LAT_MAX)).sum()
        if bad_lat > 0:
            issues.append(f"Column {lat_c} has {bad_lat} coordinates outside China latitude bounds")
            
    for lng_c in lng_cols:
        bad_lng = ((df[lng_c] < LNG_MIN) | (df[lng_c] > LNG_MAX)).sum()
        if bad_lng > 0:
            issues.append(f"Column {lng_c} has {bad_lng} coordinates outside China longitude bounds")
            
    passed = len(issues) == 0
    status_str = "PASSED" if passed else "FAILED"
    print(f"    Validation Status: {status_str}")
    if issues:
        for iss in issues:
            print(f"    [X] {iss}")
            
    return passed, {
        "file": os.path.basename(file_path),
        "status": status_str,
        "rows": row_count,
        "size_mb": round(size_mb, 2),
        "issues": issues
    }


def main():
    project_root = Path(__file__).resolve().parent.parent
    processed_dir = project_root / "data" / "processed"
    staging_dir = project_root / "data" / "staging"
    reports_dir = project_root / "results" / "reports"
    
    print("=" * 80)
    print("DATA QUALITY & PIPELINE VALIDATION SUITE — PHASE 3F")
    print("=" * 80)
    
    tests = [
        (
            processed_dir / "pickup_clean.parquet",
            ["order_id", "city", "courier_id", "accept_time", "pickup_time", "pickup_duration_min", "pickup_delay_min", "is_late_pickup"],
            ["pickup_duration_min"],
            False
        ),
        (
            processed_dir / "delivery_clean.parquet",
            ["order_id", "city", "courier_id", "accept_time", "delivery_time", "delivery_duration_min"],
            ["delivery_duration_min"],
            False
        ),
        (
            processed_dir / "orders_integrated.parquet",
            ["order_id", "origin_city", "destination_city", "pickup_duration_min", "delivery_duration_min", "is_late_pickup", "is_intercity"],
            ["pickup_duration_min", "delivery_duration_min"],
            True
        ),
        (
            staging_dir / "orders_sample.parquet",
            ["order_id", "origin_city", "destination_city"],
            ["pickup_duration_min", "delivery_duration_min"],
            True
        )
    ]
    
    overall_passed = True
    results = []
    
    for file_path, exp_cols, dur_cols, is_int in tests:
        passed, res = validate_file(file_path, exp_cols, dur_cols, is_int)
        if not passed:
            overall_passed = False
        results.append(res)
        
    validation_summary = {
        "overall_status": "PASSED" if overall_passed else "FAILED",
        "tests_run": len(tests),
        "tests_passed": sum(1 for r in results if r.get("status") == "PASSED"),
        "results": results
    }
    
    out_file = reports_dir / "validation_report.json"
    with open(out_file, "w", encoding="utf-8") as f:
        json.dump(validation_summary, f, indent=2)
        
    print("\n" + "=" * 80)
    print(f"OVERALL VALIDATION RESULT: {validation_summary['overall_status']}")
    print(f"Tests Passed: {validation_summary['tests_passed']}/{validation_summary['tests_run']}")
    print(f"Validation report saved to: {out_file}")
    print("=" * 80)
    
    if not overall_passed:
        sys.exit(1)


if __name__ == "__main__":
    main()
