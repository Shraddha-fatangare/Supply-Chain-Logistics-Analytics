#!/usr/bin/env python3
import sys
import csv

for row in csv.reader(sys.stdin):
    if not row:
        continue

    city = row[0].strip()

    if not city or city.lower() == "city":
        continue

    print(f"{city}\t1")
