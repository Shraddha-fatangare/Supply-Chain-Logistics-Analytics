#!/usr/bin/env python3
"""
Build an approximately 5 GB Parquet dataset from existing LaDe Parquet files.
- Most rows are sampled/reused from the source (clearly documented as replicated).
- A smaller share is synthetically modified to create distinct records.
- Does NOT claim that replicated rows are original unique source observations.

Run from your project root:
  python3 scripts/build_5gb_dataset.py
Optional:
  python3 scripts/build_5gb_dataset.py --target-gb 5 --unique-share 0.10
"""
import argparse
import random
import time
from pathlib import Path

import pandas as pd

try:
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:
    raise SystemExit("Install dependencies first: python3 -m pip install pandas pyarrow")

CANDIDATE_DIRS = [Path("data/raw/delivery"), Path("data/raw/pickup"), Path("data/expanded")]
OUTPUT_DIR = Path("data/expanded_5gb")
TARGET_BYTES_DEFAULT = 5 * 1024**3

def find_parquet_files():
    files = []
    for folder in CANDIDATE_DIRS:
        if folder.exists():
            files.extend(sorted(folder.rglob("*.parquet")))
    # Prefer raw source data when available; use expanded only if raw is absent.
    raw = [p for p in files if "data/raw/" in p.as_posix()]
    return raw if raw else files

def choose_column(columns, candidates):
    low = {str(c).lower(): c for c in columns}
    for candidate in candidates:
        if candidate in low:
            return low[candidate]
    return None

def make_unique_variant(df, batch_no, unique_share):
    """Modify selected fields so a subset becomes synthetic/distinct, if columns exist."""
    df = df.copy()
    n = len(df)
    if n == 0 or unique_share <= 0:
        return df
    mask = pd.Series([random.random() < unique_share for _ in range(n)], index=df.index)
    if not mask.any():
        return df

    cols = list(df.columns)
    id_col = choose_column(cols, ["order_id", "delivery_id", "waybill_id", "package_id",
                                  "tracking_id", "id", "orderid", "deliveryid"])
    time_col = choose_column(cols, ["order_time", "delivery_time", "accept_time",
                                    "create_time", "timestamp", "date"])
    # IDs get a synthetic suffix/prefix where values are strings. For numeric IDs, add a batch offset.
    if id_col:
        s = df.loc[mask, id_col]
        if pd.api.types.is_integer_dtype(df[id_col]) or pd.api.types.is_float_dtype(df[id_col]):
            try:
                df.loc[mask, id_col] = s + (batch_no * 10_000_000)
            except Exception:
                df.loc[mask, id_col] = s.astype(str) + f"_synthetic_{batch_no}"
        else:
            df.loc[mask, id_col] = s.astype(str) + f"_synthetic_{batch_no}"

    # If a date/time column is available, shift synthetic records by seconds/days.
    if time_col:
        try:
            vals = pd.to_datetime(df.loc[mask, time_col], errors="coerce")
            valid = vals.notna()
            if valid.any():
                df.loc[vals.index[valid], time_col] = vals[valid] + pd.to_timedelta(batch_no, unit="D")
        except Exception:
            pass

    # Add a provenance column if the source schema allows extra columns.
    # It clearly separates copied records from synthetic variants.
    df["record_origin"] = "replicated_source"
    df.loc[mask, "record_origin"] = "synthetic_variant"
    return df

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--target-gb", type=float, default=5.0)
    parser.add_argument("--unique-share", type=float, default=0.10,
                        help="Share of rows modified into synthetic variants (default 0.10)")
    parser.add_argument("--compression", default="snappy", choices=["snappy", "zstd", "gzip", "none"])
    args = parser.parse_args()

    if not 0 <= args.unique_share <= 1:
        raise SystemExit("--unique-share must be between 0 and 1")

    files = find_parquet_files()
    if not files:
        raise SystemExit("No .parquet files found in data/raw/delivery, data/raw/pickup, or data/expanded.")

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    # Avoid accidentally appending old output on reruns.
    for p in OUTPUT_DIR.glob("*.parquet"):
        p.unlink()

    target = int(args.target_gb * 1024**3)
    compression = None if args.compression == "none" else args.compression
    written = 0
    batch_no = 0
    file_index = 0
    source_rows = 0
    total_rows = 0
    start = time.time()

    print(f"Found {len(files)} source Parquet files.")
    print(f"Target: {args.target_gb:.2f} GiB; synthetic variant share: {args.unique_share:.0%}")
    print("Output:", OUTPUT_DIR.resolve())
    print("This can take a long time and requires several GB of free disk space.")

    # Read one source file at a time to avoid loading the whole dataset into RAM.
    while written < target:
        src = files[file_index % len(files)]
        file_index += 1
        try:
            df = pd.read_parquet(src)
        except Exception as e:
            print(f"Skipping unreadable file {src}: {e}")
            if file_index > len(files) * 2:
                raise SystemExit("Could not read enough source files.")
            continue

        if df.empty:
            continue
        source_rows += len(df)
        batch_no += 1
        # Alternate between unmodified copies and synthetic variants; all output is labelled.
        df = make_unique_variant(df, batch_no, args.unique_share)
        out_path = OUTPUT_DIR / f"part-{batch_no:05d}.parquet"
        df.to_parquet(out_path, index=False, compression=compression)
        written += out_path.stat().st_size
        total_rows += len(df)
        print(f"[{batch_no:04d}] {out_path.name}: {out_path.stat().st_size/1024**2:.1f} MiB | total {written/1024**3:.2f} GiB")
        del df

    manifest = OUTPUT_DIR / "DATASET_NOTES.txt"
    manifest.write_text(
        "Dataset provenance notes\n"
        "========================\n"
        f"Target size: {args.target_gb:.2f} GiB (actual: {written/1024**3:.3f} GiB)\n"
        f"Unique-variant setting: {args.unique_share:.0%}\n"
        f"Parquet batches written: {batch_no}\n"
        f"Rows processed across batches (not guaranteed unique): {total_rows}\n\n"
        "IMPORTANT: This is a demonstration dataset made by reusing source rows and modifying a subset.\n"
        "It is NOT an all-unique copy of the original LaDe dataset. Report source data and synthetic/replicated\n"
        "records separately. Synthetic variants only modify recognized ID/time fields when present; inspect\n"
        "the schema and DATASET_NOTES before making claims. The record_origin column labels provenance.\n"
    )
    print(f"\nFinished: {written/1024**3:.3f} GiB written in {time.time()-start:.1f} seconds.")
    print(f"Notes: {manifest}")
    print("Next: run the R script on results/city_counts.tsv for visualization.")

if __name__ == "__main__":
    main()
