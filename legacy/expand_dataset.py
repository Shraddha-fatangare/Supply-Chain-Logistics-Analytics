from pathlib import Path
import pyarrow.parquet as pq
import pyarrow as pa

PROJECT_DIR = Path.home() / "Documents" / "supply-chain-logistics"
RAW_DIR = PROJECT_DIR / "data" / "raw"
EXPANDED_DIR = PROJECT_DIR / "data" / "expanded"

TARGET_BYTES = int(1.2 * 1024**3)
CHUNK_SIZE = 100_000

EXPANDED_DIR.mkdir(parents=True, exist_ok=True)

files = sorted(RAW_DIR.rglob("*.parquet"))

if not files:
    raise FileNotFoundError(f"No Parquet files found in {RAW_DIR}")

original_size = sum(f.stat().st_size for f in files)
print(f"Original dataset: {original_size / 1024**2:.2f} MiB")
print(f"Target expanded dataset: {TARGET_BYTES / 1024**2:.2f} MiB")

# Estimate the number of full copies required.
copies = TARGET_BYTES // original_size + 1

for copy_num in range(1, copies + 1):
    print(f"\nCreating copy {copy_num} of {copies}...")

    for file_path in files:
        relative_path = file_path.relative_to(RAW_DIR)
        output_path = (
            EXPANDED_DIR / f"copy_{copy_num}" / relative_path
        )
        output_path.parent.mkdir(parents=True, exist_ok=True)

        parquet_file = pq.ParquetFile(file_path)

        with pq.ParquetWriter(
            output_path,
            parquet_file.schema_arrow,
            compression="snappy"
        ) as writer:
            for batch in parquet_file.iter_batches(
                batch_size=CHUNK_SIZE
            ):
                writer.write_batch(batch)

        print(f"Created: {output_path.name}")

    current_size = sum(
        p.stat().st_size
        for p in EXPANDED_DIR.rglob("*.parquet")
    )
    print(f"Current expanded size: {current_size / 1024**2:.2f} MiB")

    if current_size >= TARGET_BYTES:
        break

print("\nDataset expansion finished.")
print("Original files remain unchanged.")
