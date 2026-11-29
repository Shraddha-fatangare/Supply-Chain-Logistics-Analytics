import glob
import pyarrow.parquet as pq
import pyarrow.csv as pacsv
import os

files = glob.glob("data/raw/delivery/**/*.parquet", recursive=True)
output_dir = "data/processed"
os.makedirs(output_dir, exist_ok=True)

for i, file in enumerate(files, 1):
    table = pq.read_table(file, columns=["city"])
    output_file = os.path.join(output_dir, f"delivery_{i}.csv")
    pacsv.write_csv(table, output_file)
    print(f"Created {output_file}: {table.num_rows} rows")

print("Conversion complete.")
