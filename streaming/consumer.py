#!/usr/bin/env python3
"""
streaming/consumer.py
Phase 7B: Continuous real-time logistics stream consumer.

Responsibilities:
- Ingests events from Kafka broker or file-stream pipe
- Validates schema and types against event_schema.py
- Detects and drops duplicate event IDs without double counting
- Quarantines malformed events to data/streaming/rejected/
- Computes stateful order lifecycle metrics in memory (metrics.py)
- Appends processed events to persistent rotating JSONL files (storage.py)
- Flushes real-time snapshot to data/streaming/live_metrics.json for dashboard
- Supports graceful shutdown and restart.
"""

import argparse
import json
import os
import signal
import sys
import time
from datetime import datetime
from pathlib import Path

from streaming.event_schema import validate_event
from streaming.metrics import LiveMetricsTracker
from streaming.storage import EventStorage

STREAM_TOPIC = "logistics-events"


class LogisticsConsumer:
    def __init__(self, bootstrap_servers="localhost:9092", poll_timeout_ms=1000):
        self.project_root = Path(__file__).resolve().parent.parent
        self.stream_dir = self.project_root / "data" / "streaming"
        self.pipe_file = self.stream_dir / "stream_pipe.jsonl"
        self.pipe_file.parent.mkdir(parents=True, exist_ok=True)

        self.storage = EventStorage(base_dir=self.stream_dir)
        self.metrics = LiveMetricsTracker()
        self.running = True

        # Signal handlers for graceful exit
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

        self.kafka_consumer = self._init_kafka(bootstrap_servers, poll_timeout_ms)

    def _signal_handler(self, sig, frame):
        print("\n[Consumer] Shutdown signal received. Finalizing persistent state...")
        self.running = False

    def _init_kafka(self, bootstrap_servers, poll_timeout_ms):
        try:
            from kafka import KafkaConsumer
            consumer = KafkaConsumer(
                STREAM_TOPIC,
                bootstrap_servers=bootstrap_servers,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id="logistics-analytics-group",
                consumer_timeout_ms=poll_timeout_ms,
                value_deserializer=lambda x: json.loads(x.decode("utf-8"))
            )
            print(f"[Consumer] Subscribed to Kafka topic '{STREAM_TOPIC}' on {bootstrap_servers}")
            return consumer
        except Exception as e:
            print(f"[Consumer] Kafka connection unavailable ({e}). Using file-stream mode on {self.pipe_file.name}")
            return None

    def process_raw_record(self, raw_data):
        # 1. Validation
        is_valid, event, reason = validate_event(raw_data)
        if not is_valid:
            self.metrics.record_invalid()
            self.storage.append_rejected(raw_data, reason)
            return

        # 2. Deduplication
        if self.metrics.is_duplicate(event.event_id):
            return

        # 3. Stateful metric processing
        self.metrics.process_event(event)

        # 4. Persistent storage append
        self.storage.append_event(event.to_dict())

    def run(self, max_idle_seconds=0):
        print("=" * 75)
        print("LOGISTICS REAL-TIME STREAM CONSUMER — PHASE 7B")
        print("=" * 75)

        last_flush = time.time()
        idle_start = None
        file_pos = 0

        # Ensure file exists for file-stream mode
        if not self.pipe_file.exists():
            self.pipe_file.touch()

        while self.running:
            records_processed = 0

            # 1. Read from Kafka if available
            if self.kafka_consumer:
                raw_messages = self.kafka_consumer.poll(timeout_ms=500)
                for topic_partition, msgs in raw_messages.items():
                    for msg in msgs:
                        self.process_raw_record(msg.value)
                        records_processed += 1
            else:
                # 2. File-stream pipe consumer
                if self.pipe_file.exists():
                    with open(self.pipe_file, "r", encoding="utf-8") as f:
                        f.seek(file_pos)
                        lines = f.readlines()
                        file_pos = f.tell()

                    for line in lines:
                        line_str = line.strip()
                        if line_str:
                            try:
                                data = json.loads(line_str)
                                self.process_raw_record(data)
                                records_processed += 1
                            except Exception as err:
                                self.metrics.record_invalid()
                                self.storage.append_rejected(line_str, str(err))

            # Update metrics checkpoint every 1 second
            if time.time() - last_flush >= 1.0 or records_processed > 0:
                snapshot = self.metrics.get_snapshot()
                self.storage.save_metrics(snapshot)
                last_flush = time.time()

                if records_processed > 0:
                    print(f"[Consumer] Processed {records_processed} events | Total: {snapshot['total_events']} | Active: {snapshot['orders_in_progress']} | Delivered: {snapshot['completed_deliveries']} | Dupes: {snapshot['duplicate_events']} | Invalids: {snapshot['invalid_events']}")

            if records_processed == 0:
                if idle_start is None:
                    idle_start = time.time()
                elif max_idle_seconds > 0 and (time.time() - idle_start) >= max_idle_seconds:
                    print(f"[Consumer] Idle timeout of {max_idle_seconds}s reached. Exiting.")
                    break
                time.sleep(0.2)
            else:
                idle_start = None

        # Final checkpoint on shutdown
        self.storage.save_metrics(self.metrics.get_snapshot())
        print("[Consumer] Final metrics state saved. Consumer stopped cleanly.")


def main():
    parser = argparse.ArgumentParser(description="Logistics Real-Time Stream Consumer")
    parser.add_argument("--max-idle", type=int, default=0, help="Exit after N seconds of no events (0 for continuous)")
    args = parser.parse_args()

    consumer = LogisticsConsumer()
    consumer.run(max_idle_seconds=args.max_idle)


if __name__ == "__main__":
    main()
