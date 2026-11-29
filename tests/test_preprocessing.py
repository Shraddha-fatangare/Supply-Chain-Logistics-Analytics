#!/usr/bin/env python3
"""
tests/test_preprocessing.py
Unit tests for data cleaning, coordinate bounds, duration math, and feature extraction.
"""

import unittest
import numpy as np
import pandas as pd
from scripts.preprocess_data import haversine_vectorized, LAT_MIN, LAT_MAX, LNG_MIN, LNG_MAX


class TestPreprocessingPipeline(unittest.TestCase):

    def test_haversine_distance(self):
        # Distance between Hangzhou and Shanghai (~160-180 km)
        lat_hz, lng_hz = 30.2741, 120.1551
        lat_sh, lng_sh = 31.2304, 121.4737
        dist = haversine_vectorized(lat_hz, lng_hz, lat_sh, lng_sh)
        self.assertGreater(dist, 150.0)
        self.assertLess(dist, 190.0)

    def test_haversine_zero_distance(self):
        # Distance to identical point must be 0
        dist = haversine_vectorized(30.0, 120.0, 30.0, 120.0)
        self.assertAlmostEqual(dist, 0.0, places=3)

    def test_coordinate_bounds(self):
        # Hangzhou coordinates are valid
        self.assertTrue(LAT_MIN <= 30.27 <= LAT_MAX)
        self.assertTrue(LNG_MIN <= 120.15 <= LNG_MAX)
        # Coordinates outside China bounds must be rejected
        self.assertFalse(LAT_MIN <= 0.0 <= LAT_MAX)
        self.assertFalse(LNG_MIN <= 200.0 <= LNG_MAX)

    def test_duration_calculation(self):
        t_accept = pd.to_datetime(["2023-08-21 10:00:00"])
        t_pickup = pd.to_datetime(["2023-08-21 10:45:00"])
        dur = (t_pickup - t_accept).total_seconds() / 60.0
        self.assertEqual(dur[0], 45.0)

    def test_sla_lateness_flag(self):
        t_win_end = pd.to_datetime(["2023-08-21 11:00:00", "2023-08-21 11:00:00"])
        t_pickup = pd.to_datetime(["2023-08-21 10:50:00", "2023-08-21 11:15:00"])
        delay = (t_pickup - t_win_end).total_seconds() / 60.0
        is_late = (delay > 0).astype(int)
        self.assertEqual(is_late[0], 0)  # On time (early by 10 mins)
        self.assertEqual(is_late[1], 1)  # Late by 15 mins


if __name__ == "__main__":
    unittest.main()
