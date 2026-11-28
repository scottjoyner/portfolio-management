"""Tests for trading_system.core.pnl_attribution."""
import unittest

from trading_system.core.pnl_attribution import (
    realized_pnl_by_symbol,
    realized_pnl_by_strategy,
    realized_summary,
    unrealized_pnl,
    total_pnl,
    daily_realized_series,
)


class TestPnLAttribution(unittest.TestCase):
    def setUp(self):
        self.trades = [
            {"symbol": "BTC", "currency": "BTC", "strategy": "s1", "pnl_usd": 10.0,
             "timestamp": "2026-01-01T12:00:00"},
            {"symbol": "BTC", "currency": "BTC", "strategy": "s1", "pnl_usd": -3.0,
             "timestamp": "2026-01-02T12:00:00"},
            {"symbol": "ETH", "currency": "ETH", "strategy": "s2", "pnl_usd": 5.0,
             "timestamp": 1735776000},
        ]

    def test_realized_by_symbol(self):
        out = realized_pnl_by_symbol(self.trades)
        self.assertAlmostEqual(out["BTC"], 7.0)
        self.assertAlmostEqual(out["ETH"], 5.0)

    def test_realized_by_strategy(self):
        out = realized_pnl_by_strategy(self.trades)
        self.assertAlmostEqual(out["s1"], 7.0)
        self.assertAlmostEqual(out["s2"], 5.0)

    def test_realized_summary(self):
        s = realized_summary(self.trades)
        self.assertIn("BTC|s1", s)
        self.assertEqual(s["BTC|s1"].trades, 2)
        self.assertEqual(s["BTC|s1"].wins, 1)
        self.assertEqual(s["BTC|s1"].losses, 1)
        self.assertAlmostEqual(s["BTC|s1"].win_rate, 0.5)

    def test_unrealized(self):
        positions = [{"symbol": "BTC", "quantity": 1.0, "avg_cost": 100.0, "current_price": 105.0}]
        u = unrealized_pnl(positions)
        self.assertEqual(len(u), 1)
        self.assertAlmostEqual(u[0].pnl_usd, 5.0)
        self.assertAlmostEqual(u[0].pnl_pct, 5.0)

    def test_unrealized_cost_basis_total(self):
        positions = [{"symbol": "BTC", "quantity": 2.0, "cost_basis": 200.0, "current_price": 105.0}]
        u = unrealized_pnl(positions)
        self.assertAlmostEqual(u[0].avg_cost, 100.0)
        self.assertAlmostEqual(u[0].pnl_usd, 10.0)

    def test_total_pnl(self):
        positions = [{"symbol": "BTC", "quantity": 1.0, "avg_cost": 100.0, "current_price": 105.0}]
        t = total_pnl(self.trades, positions)
        self.assertAlmostEqual(t["realized_usd"], 12.0)
        self.assertAlmostEqual(t["unrealized_usd"], 5.0)
        self.assertAlmostEqual(t["total_usd"], 17.0)

    def test_daily_series(self):
        s = daily_realized_series(self.trades)
        self.assertIn("2026-01-01", s)
        self.assertAlmostEqual(s["2026-01-01"], 10.0)
        self.assertAlmostEqual(s["2026-01-02"], -3.0)

    def test_empty(self):
        self.assertEqual(total_pnl([], []), {"realized_usd": 0.0, "unrealized_usd": 0.0, "total_usd": 0.0})


if __name__ == "__main__":
    unittest.main()
