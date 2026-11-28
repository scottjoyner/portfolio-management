"""Tests for TradingHealthMonitor."""
import unittest

from trading_system.health.monitor import TradingHealthMonitor


class TestHealthMonitor(unittest.TestCase):
    def test_tick_returns_structure(self):
        m = TradingHealthMonitor()
        out = m.tick(100.0)
        self.assertIn("exposure_multiplier", out)
        self.assertIn("action", out)
        self.assertIn("reconciliation_trust", out)
        self.assertFalse(out["feed_stale"])

    def test_drawdown_reduces_exposure(self):
        m = TradingHealthMonitor()
        m.tick(100.0)
        out = m.tick(90.0)
        self.assertLess(out["exposure_multiplier"], 1.0)

    def test_recon_trust_propagated(self):
        m = TradingHealthMonitor()
        m.recon.reconciler.apply_event("e1", "o1", "OPEN")
        m.recon.run_open_orders(set())
        out = m.tick(100.0)
        self.assertEqual(out["reconciliation_trust"], "DEGRADED")


if __name__ == "__main__":
    unittest.main()
