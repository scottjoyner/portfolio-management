"""Tests for feed staleness monitor."""
import unittest
import time

from trading_system.monitoring.feed_staleness import FeedStalenessMonitor


class TestFeedStaleness(unittest.TestCase):
    def test_never_updated_is_stale(self):
        m = FeedStalenessMonitor(stale_threshold_s=10.0)
        self.assertTrue(m.is_stale())
        self.assertEqual(m.age_s(), float("inf"))

    def test_fresh_after_update(self):
        m = FeedStalenessMonitor(stale_threshold_s=10.0)
        now = 1000.0
        m.mark_updated(now)
        self.assertFalse(m.is_stale(now + 5))
        self.assertAlmostEqual(m.age_s(now + 5), 5.0)

    def test_stale_after_threshold(self):
        m = FeedStalenessMonitor(stale_threshold_s=10.0)
        now = 1000.0
        m.mark_updated(now)
        self.assertTrue(m.is_stale(now + 15))

    def test_custom_now(self):
        m = FeedStalenessMonitor(stale_threshold_s=5.0)
        m.mark_updated(100.0)
        self.assertAlmostEqual(m.age_s(103.0), 3.0)


if __name__ == "__main__":
    unittest.main()
