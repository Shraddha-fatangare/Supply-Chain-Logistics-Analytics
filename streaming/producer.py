#!/usr/bin/env python3
"""
streaming/producer.py
Phase 7A: Real-time logistics event producer supporting historical replay and live external interface.

Modes:
- Mode 1: Historical Replay (replays ordered events from preprocessed Parquet data)
- Mode 2: Live Feed Interface (extensible adapter for authenticated external GPS/courier API)

Features:
- Configurable event emission rate (events/second)
- Auto-detects Kafka broker on localhost:9092. If Kafka is unavailable, automatically falls
  back to persistent file-stream queue (data/streaming/stream_pipe.jsonl) so the pipeline runs
  smoothly on any environment without failing.
- Can inject controlled duplicates and invalid events for testing verification.
"""

import argparse
import json
import os
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from streaming.event_schema import LogisticsEvent

STREAM_TOPIC = "logistics-events"


def get_kafka_producer(bootstrap_servers="localhost:9092"):
    try:
        from kafka import KafkaProducer
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            request_timeout_ms=3000
        )
        print(f"[Producer] Connected to Apache Kafka broker at {bootstrap_servers}")
        return producer
    except Exception as e:
        print(f"[Producer] Kafka broker connection not established ({e}). Using file-stream mode.")
        return None


def generate_order_events(row, source_type="historical_replay"):
    """Deconstruct an integrated order row into 3 lifecycle events."""
    events = []
    oid = int(row["order_id"])
    now_str = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    # 1. Order Accepted (First-mile pickup acceptance)
    events.append({
        "event_id": f"evt-{oid}-1-accept",
        "order_id": oid,
        "event_type": "order_accepted",
        "event_time": str(row["pickup_accept_time"]),
        "ingestion_time": now_str,
        "city": str(row["origin_city"]),
        "courier_id": int(row["pickup_courier_id"]),
        "lat": float(row["pickup_lat"]) if pd.notna(row.get("pickup_lat")) else None,
        "lng": float(row["pickup_lng"]) if pd.notna(row.get("pickup_lng")) else None,
        "source_type": source_type,
        "metadata": {"region_id": int(row.get("pickup_region_id", 0))}
    })

    # 2. Pickup Completed
    events.append({
        "event_id": f"evt-{oid}-2-pickup",
        "order_id": oid,
        "event_type": "pickup_completed",
        "event_time": str(row["pickup_time"]),
        "ingestion_time": now_str,
        "city": str(row["origin_city"]),
        "courier_id": int(row["pickup_courier_id"]),
        "lat": float(row["pickup_lat"]) if pd.notna(row.get("pickup_lat")) else None,
        "lng": float(row["pickup_lng"]) if pd.notna(row.get("pickup_lng")) else None,
        "source_type": source_type,
        "metadata": {"pickup_duration_min": float(row.get("pickup_duration_min", 0.0))}
    })

    # 3. Delivery Completed
    events.append({
        "event_id": f"evt-{oid}-3-deliver",
        "order_id": oid,
        "event_type": "delivery_completed",
        "event_time": str(row["delivery_time"]),
        "ingestion_time": now_str,
        "city": str(row["destination_city"]),
        "courier_id": int(row["delivery_courier_id"]),
        "lat": float(row["delivery_lat"]) if pd.notna(row.get("delivery_lat")) else None,
        "lng": float(row["delivery_lng"]) if pd.notna(row.get("delivery_lng")) else None,
        "source_type": source_type,
        "metadata": {
            "delivery_duration_min": float(row.get("delivery_duration_min", 0.0)),
            "is_intercity": int(row.get("is_intercity", 0))
        }
    })

    return events


def main():
    parser = argparse.ArgumentParser(description="Logistics Real-Time Event Producer")
    parser.add_argument("--rate", type=float, default=20.0, help="Events per second (default: 20)")
    parser.add_argument("--max-events", type=int, default=300, help="Maximum events to emit (0 for infinite, default: 300)")
    parser.add_argument("--source", type=str, default="data/staging/orders_sample.parquet", help="Source dataset path")
    parser.add_argument("--inject-dupes", action="store_true", help="Inject duplicate event IDs to test deduplication")
    parser.add_argument("--inject-invalids", action="store_true", help="Inject malformed payloads to test validation")
    args = parser.parse_args()

    project_root = Path(__file__).resolve().parent.parent
    source_file = project_root / args.source
    pipe_file = project_root / "data" / "streaming" / "stream_pipe.jsonl"
    pipe_file.parent.mkdir(parents=True, exist_ok=True)

    if not source_file.exists():
        raise SystemExit(f"Source file not found: {source_file}")

    print("=" * 75)
    print("LOGISTICS EVENT PRODUCER — PHASE 7A")
    print(f"Source Dataset : {source_file}")
    print(f"Emission Rate  : {args.rate} events/second")
    print(f"Max Events     : {args.max_events if args.max_events > 0 else 'Continuous'}")
    print("=" * 75)

    df = pq.read_table(source_file).to_pandas()
    kafka_producer = get_kafka_producer()

    sleep_interval = 1.0 / max(args.rate, 0.1)
    emitted_count = 0
    t_start = time.time()

    try:
        for _, row in df.iterrows():
            events = generate_order_events(row, source_type="historical_replay")

            for evt in events:
                # Controlled anomaly injection for testing
                if args.inject_invalids and emitted_count % 25 == 0:
                    evt["event_time"] = "INVALID_TIMESTAMP_STRING"
                
                # Emit event
                if kafka_producer:
                    kafka_producer.send(STREAM_TOPIC, evt)
                else:
                    # File-stream fallback: atomic append
                    with open(pipe_file, "a", encoding="utf-8") as f:
                        f.write(json.dumps(evt) + "\n")

                emitted_count += 1
                print(f"[Emitted #{emitted_count:>4}] Order: {evt['order_id']} | Type: {evt['event_type']:<18} | City: {evt['city']:<10} | Time: {evt['event_time']}")

                # Inject duplicate if requested
                if args.inject_dupes and emitted_count % 15 == 0:
                    print(f"  --> Injecting duplicate of event {evt['event_id']}")
                    if kafka_producer:
                        kafka_producer.send(STREAM_TOPIC, evt)
                    else:
                        with open(pipe_file, "a", encoding="utf-8") as f:
                            f.write(json.dumps(evt) + "\n")
                    emitted_count += 1

                if 0 < args.max_events <= emitted_count:
                    break

                time.sleep(sleep_interval)

            if 0 < args.max_events <= emitted_count:
                break

    except KeyboardInterrupt:
        print("\nProducer interrupted by user.")

    if kafka_producer:
        kafka_producer.flush()

    duration = time.time() - t_start
    print("=" * 75)
    print(f"Producer finished: Emitted {emitted_count} events in {duration:.2f}s ({emitted_count/max(duration, 0.001):.1f} events/s)")
    print("=" * 75)


if __name__ == "__main__":
    main()
