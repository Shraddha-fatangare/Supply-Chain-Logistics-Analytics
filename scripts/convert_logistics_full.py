import os
import glob
import pyarrow.parquet as pq
import pyarrow.csv as pacsv

input_dir = "data/expanded_5gb"
output_dir = "data/logistics_full_csv"

columns = [
    "order_id",
    "region_id",
    "city",
    "courier_id",
    "lng",
    "lat",
    "aoi_id",
    "aoi_type",
    "accept_time",
    "accept_gps_time",
    "accept_gps_lng",
    "accept_gps_lat",
    "delivery_time",
    "delivery_gps_time",
    "delivery_gps_lng",
    "delivery_gps_lat",
    "ds",
    "record_origin",
]

files = sorted(glob.glob(os.path.join(input_dir, "*.parquet")))

if not files:
    raise SystemExit(f"No Parquet files found in {input_dir}")

os.makedirs(output_dir, exist_ok=True)

total_rows = 0

for i, file in enumerate(files, 1):
    table = pq.read_table(file, columns=columns)

    output_file = os.path.join(output_dir, f"part_{i:05d}.csv")
    pacsv.write_csv(table, output_file)

    total_rows += table.num_rows
    print(f"[{i}/{len(files)}] {os.path.basename(file)}: {table.num_rows:,} rows")

print(f"\nConversion complete. Files: {len(files)}")
print(f"Total rows converted: {total_rows:,}")
print(f"Output folder: {output_dir}")
