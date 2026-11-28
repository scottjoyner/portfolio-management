"""Tests for tax-loss harvesting helpers."""
import unittest
from datetime import date, timedelta

from trading_system.tax.tlh import is_wash_sale, harvestable_loss


class TestTLH(unittest.TestCase):
    def test_allowed_no_conflict(self):
        r = is_wash_sale("AAPL", date(2026, 1, 15), [])
        self.assertTrue(r.allowed)

    def test_wash_sale_within_window(self):
        trades = [{"symbol": "AAPL", "side": "BUY", "date": "2026-01-10"}]
        r = is_wash_sale("AAPL", date(2026, 1, 15), trades, window_days=30)
        self.assertFalse(r.allowed)

    def test_outside_window_allowed(self):
        trades = [{"symbol": "AAPL", "side": "BUY", "date": "2025-11-01"}]
        r = is_wash_sale("AAPL", date(2026, 1, 15), trades, window_days=30)
        self.assertTrue(r.allowed)

    def test_substantially_identical(self):
        trades = [{"symbol": "VOO", "side": "BUY", "date": "2026-01-12"}]
        r = is_wash_sale("SPY", date(2026, 1, 15), trades, substantially_identical={"SPY": ["VOO"]})
        self.assertFalse(r.allowed)

    def test_sell_not_conflict(self):
        trades = [{"symbol": "AAPL", "side": "SELL", "date": "2026-01-10"}]
        r = is_wash_sale("AAPL", date(2026, 1, 15), trades)
        self.assertTrue(r.allowed)

    def test_harvestable_loss(self):
        self.assertAlmostEqual(harvestable_loss(100.0, 80.0), 20.0)
        self.assertEqual(harvestable_loss(100.0, 110.0), 0.0)
        self.assertEqual(harvestable_loss(100.0, 95.0, min_loss=10.0), 0.0)


if __name__ == "__main__":
    unittest.main()
