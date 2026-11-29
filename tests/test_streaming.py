#!/usr/bin/env python3
"""
tests/test_streaming.py
Unit and integration tests for real-time event validation, deduplication, and order state lifecycle.
"""

import unittest
from streaming.event_schema import LogisticsEvent, validate_event
from streaming.metrics import LiveMetricsTracker


class TestStreamingPipeline(unittest.TestCase):

    def setUp(self):
        self.tracker = LiveMetricsTracker()

    def test_valid_event_schema(self):
        raw = {
            "event_id": "evt-1001-1",
            "order_id": 1001,
            "event_type": "order_accepted",
            "event_time": "2023-08-21 14:00:00",
            "ingestion_time": "2023-08-21 14:00:05",
            "city": "Hangzhou",
            "courier_id": 501,
            "lat": 30.27,
            "lng": 120.15,
            "source_type": "historical_replay"
        }
        is_valid, event, reason = validate_event(raw)
        self.assertTrue(is_valid)
        self.assertEqual(reason, "")
        self.assertIsNotNone(event)
        self.assertEqual(event.order_id, 1001)

    def test_invalid_event_type(self):
        raw = {
            "event_id": "evt-1002-1",
            "order_id": 1002,
            "event_type": "PACKAGE_EXPLODED",  # Invalid type
            "event_time": "2023-08-21 14:00:00",
            "city": "Hangzhou",
            "courier_id": 501
        }
        is_valid, event, reason = validate_event(raw)
        self.assertFalse(is_valid)
        self.assertIn("Invalid event_type", reason)

    def test_deduplication(self):
        event_id = "evt-dupe-test-123"
        # First time seen: not duplicate
        self.assertFalse(self.tracker.is_duplicate(event_id))
        # Second time seen: detected as duplicate
        self.assertTrue(self.tracker.is_duplicate(event_id))
        self.assertEqual(self.tracker.duplicate_count, 1)

    def test_order_lifecycle_and_duration(self):
        # 1. Accepted at 10:00
        e1 = LogisticsEvent(
            event_id="e1", order_id=2001, event_type="order_accepted",
            event_time="2023-08-21 10:00:00", ingestion_time="2023-08-21 10:00:00",
            city="Shanghai", courier_id=88, source_type="historical_replay"
        )
        self.tracker.process_event(e1)
        snap1 = self.tracker.get_snapshot()
        self.assertEqual(snap1["orders_in_progress"], 1)
        self.assertEqual(snap1["completed_deliveries"], 0)

        # 2. Picked up at 10:30
        e2 = LogisticsEvent(
            event_id="e2", order_id=2001, event_type="pickup_completed",
            event_time="2023-08-21 10:30:00", ingestion_time="2023-08-21 10:30:00",
            city="Shanghai", courier_id=88, source_type="historical_replay"
        )
        self.tracker.process_event(e2)
        snap2 = self.tracker.get_snapshot()
        self.assertEqual(snap2["orders_in_progress"], 1)

        # 3. Delivered at 11:30 (total delivery duration = 90 mins)
        e3 = LogisticsEvent(
            event_id="e3", order_id=2001, event_type="delivery_completed",
            event_time="2023-08-21 11:30:00", ingestion_time="2023-08-21 11:30:00",
            city="Shanghai", courier_id=99, source_type="historical_replay"
        )
        self.tracker.process_event(e3)
        snap3 = self.tracker.get_snapshot()
        self.assertEqual(snap3["orders_in_progress"], 0)
        self.assertEqual(snap3["completed_deliveries"], 1)
        self.assertEqual(snap3["avg_delivery_duration_min"], 90.0)

    def test_out_of_order_events(self):
        # Delivery event arrives BEFORE acceptance event
        e_deliv = LogisticsEvent(
            event_id="e_deliv", order_id=3001, event_type="delivery_completed",
            event_time="2023-08-21 12:00:00", ingestion_time="2023-08-21 12:00:00",
            city="Chongqing", courier_id=77, source_type="historical_replay"
        )
        # Should process without exception
        self.tracker.process_event(e_deliv)
        snap = self.tracker.get_snapshot()
        self.assertEqual(snap["completed_deliveries"], 1)


if __name__ == "__main__":
    unittest.main()
