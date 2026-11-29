import glob
import os
import pyarrow.parquet as pq
import pyarrow.csv as pacsv

input_dir = "data/expanded_5gb"
output_dir = "data/processed_5gb"

os.makedirs(output_dir, exist_ok=True)

files = sorted(glob.glob(
    os.path.join(input_dir, "**", "*.parquet"),
    recursive=True
))

if not files:
    raise SystemExit(f"No Parquet files found in {input_dir}")

total_rows = 0

for i, file in enumerate(files, 1):
    table = pq.read_table(file, columns=["city"])

    output_file = os.path.join(output_dir, f"part_{i:05d}.csv")
    pacsv.write_csv(table, output_file)

    total_rows += table.num_rows
    print(f"[{i}/{len(files)}] {file} -> {output_file}: {table.num_rows:,} rows")

print(f"\nConversion complete. Files: {len(files)}")
print(f"Total rows converted: {total_rows:,}")
print(f"Output folder: {output_dir}")
