"""
streaming/metrics.py
Phase 7C: Real-time stream metrics engine with order lifecycle state machine.

Tracks:
- Total events received and throughput per minute.
- Event breakdown by type (order_accepted, pickup_completed, delivery_completed).
- Active orders in progress (order_accepted but not delivered).
- Completed deliveries and average delivery duration.
- City-level real-time activity distribution.
- Duplicate and invalid event detection counters.
- Out-of-order and late-arriving event handling.
- SLA breach / late-delivery alerts.
- Circular buffer of the last N events for dashboard inspection.
"""

from collections import deque, Counter
from datetime import datetime
import threading
from typing import Dict, Any, List, Optional
from streaming.event_schema import LogisticsEvent


class LiveMetricsTracker:
    def __init__(self, max_recent_events: int = 50):
        self.lock = threading.Lock()
        self.start_time = datetime.now()
        
        # Event counters
        self.total_events = 0
        self.event_type_counts = Counter()
        self.city_counts = Counter()
        self.duplicate_count = 0
        self.invalid_count = 0
        
        # Order lifecycle state machine:
        # order_id -> { "status": str, "accept_time": dt, "pickup_time": dt, "delivery_time": dt, "city": str }
        self.order_states: Dict[int, Dict[str, Any]] = {}
        
        # Metrics
        self.completed_deliveries = 0
        self.total_delivery_duration_min = 0.0
        self.late_delivery_alerts = 0
        
        # Recent events for live stream display
        self.recent_events = deque(maxlen=max_recent_events)
        
        # Set of seen event IDs for deduplication
        self.seen_event_ids = set()

    def is_duplicate(self, event_id: str) -> bool:
        with self.lock:
            if event_id in self.seen_event_ids:
                self.duplicate_count += 1
                return True
            self.seen_event_ids.add(event_id)
            # Cap memory for seen event IDs at 200,000
            if len(self.seen_event_ids) > 200000:
                self.seen_event_ids.clear()
            return False

    def record_invalid(self):
        with self.lock:
            self.invalid_count += 1

    def process_event(self, event: LogisticsEvent):
        with self.lock:
            self.total_events += 1
            self.event_type_counts[event.event_type] += 1
            self.city_counts[event.city] += 1
            
            # Store in recent events buffer
            self.recent_events.appendleft({
                "event_id": event.event_id,
                "order_id": event.order_id,
                "event_type": event.event_type,
                "city": event.city,
                "courier_id": event.courier_id,
                "event_time": event.event_time,
                "source": event.source_type
            })

            # Order lifecycle state tracking
            oid = event.order_id
            if oid not in self.order_states:
                self.order_states[oid] = {
                    "city": event.city,
                    "status": "created",
                    "accept_time": None,
                    "pickup_time": None,
                    "delivery_time": None
                }

            state = self.order_states[oid]
            etime = datetime.strptime(event.event_time, "%Y-%m-%d %H:%M:%S")

            if event.event_type == "order_accepted":
                state["status"] = "in_progress"
                state["accept_time"] = etime
            elif event.event_type == "pickup_completed":
                state["pickup_time"] = etime
                if state["status"] != "delivered":
                    state["status"] = "in_transit"
            elif event.event_type == "delivery_completed":
                state["status"] = "delivered"
                state["delivery_time"] = etime
                self.completed_deliveries += 1

                # If accept_time is available, calculate delivery duration
                if state["accept_time"]:
                    dur_min = (etime - state["accept_time"]).total_seconds() / 60.0
                    if 0 <= dur_min <= 1440:
                        self.total_delivery_duration_min += dur_min
                        # If duration exceeds standard delivery threshold (e.g., 360 mins / 6 hrs), flag alert
                        if dur_min > 360.0:
                            self.late_delivery_alerts += 1
                else:
                    # Out-of-order scenario: delivery completed before accept arrived
                    pass

    def get_snapshot(self) -> Dict[str, Any]:
        with self.lock:
            elapsed_sec = (datetime.now() - self.start_time).total_seconds()
            events_per_min = (self.total_events / max(elapsed_sec, 1)) * 60.0
            
            # Active in-progress orders
            active_orders = sum(1 for s in self.order_states.values() if s["status"] in ("in_progress", "in_transit"))
            
            avg_delivery_dur = (
                round(self.total_delivery_duration_min / max(self.completed_deliveries, 1), 2)
                if self.completed_deliveries > 0 else 0.0
            )

            return {
                "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                "total_events": self.total_events,
                "events_per_minute": round(events_per_min, 1),
                "orders_in_progress": active_orders,
                "completed_deliveries": self.completed_deliveries,
                "avg_delivery_duration_min": avg_delivery_dur,
                "duplicate_events": self.duplicate_count,
                "invalid_events": self.invalid_count,
                "late_delivery_alerts": self.late_delivery_alerts,
                "event_types": dict(self.event_type_counts),
                "city_activity": dict(self.city_counts.most_common(10)),
                "recent_events": list(self.recent_events)
            }
