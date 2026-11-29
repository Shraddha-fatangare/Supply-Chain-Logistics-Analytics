#!/usr/bin/env python3
"""
scripts/mapper.py
Phase 5: Multi-Metric Hadoop MapReduce Mapper for Logistics Order Data.

Input format: CSV records (standard input)
Header:
  order_id,pickup_region_id,origin_city,pickup_courier_id,pickup_accept_time,
  pickup_time,time_window_start,time_window_end,pickup_lat,pickup_lng,
  pickup_duration_min,pickup_delay_min,is_late_pickup,pickup_gps_dist_km,
  pickup_ds,delivery_region_id,destination_city,delivery_courier_id,
  delivery_accept_time,delivery_time,delivery_lat,delivery_lng,
  delivery_duration_min,delivery_gps_dist_km,delivery_ds,total_transit_min,is_intercity

Output format (tab-delimited):
  city \t count \t pickup_duration_min \t delivery_duration_min \t is_late_pickup
"""

import sys
import csv


def main():
    reader = csv.reader(sys.stdin)
    header = None
    col_idx = {}
    
    for row in reader:
        if not row:
            continue
            
        # Detect and store header indices
        if header is None:
            # Check if this row is the header
            if "order_id" in row or "origin_city" in row:
                header = [c.strip() for c in row]
                col_idx = {name: i for i, name in enumerate(header)}
                continue
            else:
                # If no header row was passed, fallback to default schema indices
                # origin_city=2, pickup_duration_min=10, is_late_pickup=12, delivery_duration_min=22
                col_idx = {
                    "origin_city": 2,
                    "pickup_duration_min": 10,
                    "is_late_pickup": 12,
                    "delivery_duration_min": 22
                }
                
        try:
            city = row[col_idx["origin_city"]].strip()
            if not city or city.lower() == "origin_city":
                continue
                
            pickup_dur = float(row[col_idx["pickup_duration_min"]])
            delivery_dur = float(row[col_idx["delivery_duration_min"]])
            is_late = int(float(row[col_idx["is_late_pickup"]]))
            
            # Emit key and multi-metric value tuple
            print(f"{city}\t1\t{pickup_dur:.2f}\t{delivery_dur:.2f}\t{is_late}")
            
        except (ValueError, IndexError, KeyError):
            # Gracefully ignore malformed or truncated rows without crashing
            continue


if __name__ == "__main__":
    main()
