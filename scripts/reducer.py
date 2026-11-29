#!/usr/bin/env python3
"""
scripts/reducer.py
Phase 5: Multi-Metric Hadoop MapReduce Reducer for Logistics Order Data.

Input format: Sorted tab-delimited records from mapper
  city \t count \t pickup_duration_min \t delivery_duration_min \t is_late_pickup

Output format (tab-delimited):
  city \t order_count \t avg_pickup_dur_min \t avg_delivery_dur_min \t late_order_count \t late_order_pct
"""

import sys


def main():
    current_city = None
    order_count = 0
    total_pickup_dur = 0.0
    total_delivery_dur = 0.0
    total_late_orders = 0

    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue

        parts = line.split("\t")
        if len(parts) != 5:
            continue

        city, count_str, p_dur_str, d_dur_str, late_str = parts

        try:
            count = int(count_str)
            p_dur = float(p_dur_str)
            d_dur = float(d_dur_str)
            late = int(late_str)
        except ValueError:
            continue

        if current_city == city:
            order_count += count
            total_pickup_dur += p_dur
            total_delivery_dur += d_dur
            total_late_orders += late
        else:
            if current_city is not None and order_count > 0:
                avg_p_dur = total_pickup_dur / order_count
                avg_d_dur = total_delivery_dur / order_count
                late_pct = (total_late_orders / order_count) * 100.0
                print(f"{current_city}\t{order_count}\t{avg_p_dur:.2f}\t{avg_d_dur:.2f}\t{total_late_orders}\t{late_pct:.2f}%")

            current_city = city
            order_count = count
            total_pickup_dur = p_dur
            total_delivery_dur = d_dur
            total_late_orders = late

    # Flush final city
    if current_city is not None and order_count > 0:
        avg_p_dur = total_pickup_dur / order_count
        avg_d_dur = total_delivery_dur / order_count
        late_pct = (total_late_orders / order_count) * 100.0
        print(f"{current_city}\t{order_count}\t{avg_p_dur:.2f}\t{avg_d_dur:.2f}\t{total_late_orders}\t{late_pct:.2f}%")


if __name__ == "__main__":
    main()
