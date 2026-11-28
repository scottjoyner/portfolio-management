"""Tests for wash-sale filter."""
import unittest
from datetime import date

from trading_system.tax.filter import filter_harvest_candidates


class TestFilter(unittest.TestCase):
    def test_eligible(self):
        cands = [{"symbol": "AAPL", "cost_basis": 100.0, "market_value": 80.0, "sale_date": "2026-01-15"}]
        out = filter_harvest_candidates(cands, [])
        self.assertTrue(out[0]["eligible"])
        self.assertAlmostEqual(out[0]["harvestable_loss"], 20.0)

    def test_wash_sale_ineligible(self):
        cands = [{"symbol": "AAPL", "cost_basis": 100.0, "market_value": 80.0, "sale_date": "2026-01-15"}]
        trades = [{"symbol": "AAPL", "side": "BUY", "date": "2026-01-10"}]
        out = filter_harvest_candidates(cands, trades)
        self.assertFalse(out[0]["eligible"])
        self.assertTrue(out[0]["wash_sale"])

    def test_no_loss_ineligible(self):
        cands = [{"symbol": "AAPL", "cost_basis": 80.0, "market_value": 100.0, "sale_date": "2026-01-15"}]
        out = filter_harvest_candidates(cands, [])
        self.assertFalse(out[0]["eligible"])
        self.assertEqual(out[0]["harvestable_loss"], 0.0)


if __name__ == "__main__":
    unittest.main()
