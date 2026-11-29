"""
streaming/storage.py
Phase 7D: Persistent event storage and rotation.

Features:
- Append-only rotating JSONL storage in data/streaming/events_store/
- Quarantine log for malformed/rejected events in data/streaming/rejected/
- Real-time live metrics checkpoint in data/streaming/live_metrics.json
- Restart-safe and thread-safe.
"""

import json
import os
import threading
from datetime import datetime
from pathlib import Path
from typing import Dict, Any

DEFAULT_MAX_LINES_PER_FILE = 5000


class EventStorage:
    def __init__(self, base_dir: Path, max_lines_per_file: int = DEFAULT_MAX_LINES_PER_FILE):
        self.base_dir = Path(base_dir)
        self.store_dir = self.base_dir / "events_store"
        self.reject_dir = self.base_dir / "rejected"
        
        self.store_dir.mkdir(parents=True, exist_ok=True)
        self.reject_dir.mkdir(parents=True, exist_ok=True)
        
        self.max_lines = max_lines_per_file
        self.current_line_count = 0
        self.current_file = None
        self.lock = threading.Lock()
        
        self.metrics_file = self.base_dir / "live_metrics.json"
        self._init_current_file()

    def _init_current_file(self):
        # Find existing active file or create new
        existing = sorted(self.store_dir.glob("events_*.jsonl"))
        if existing:
            latest = existing[-1]
            with open(latest, "r", encoding="utf-8") as f:
                lines = sum(1 for _ in f)
            if lines < self.max_lines:
                self.current_file = latest
                self.current_line_count = lines
                return
                
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        self.current_file = self.store_dir / f"events_{timestamp}.jsonl"
        self.current_line_count = 0

    def append_event(self, event_dict: Dict[str, Any]):
        with self.lock:
            if self.current_line_count >= self.max_lines:
                timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
                self.current_file = self.store_dir / f"events_{timestamp}.jsonl"
                self.current_line_count = 0
                
            with open(self.current_file, "a", encoding="utf-8") as f:
                f.write(json.dumps(event_dict) + "\n")
                
            self.current_line_count += 1

    def append_rejected(self, raw_payload: Any, reason: str):
        reject_path = self.reject_dir / "rejected_events.jsonl"
        record = {
            "rejection_time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
            "reason": reason,
            "payload": raw_payload
        }
        with self.lock:
            with open(reject_path, "a", encoding="utf-8") as f:
                f.write(json.dumps(record) + "\n")

    def save_metrics(self, metrics_dict: Dict[str, Any]):
        with self.lock:
            temp_path = self.metrics_file.with_suffix(".tmp")
            with open(temp_path, "w", encoding="utf-8") as f:
                json.dump(metrics_dict, f, indent=2)
            temp_path.replace(self.metrics_file)

    def load_metrics(self) -> Dict[str, Any]:
        with self.lock:
            if self.metrics_file.exists():
                try:
                    with open(self.metrics_file, "r", encoding="utf-8") as f:
                        return json.load(f)
                except Exception:
                    pass
        return {}
