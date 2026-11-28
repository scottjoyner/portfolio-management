"""Tests for ReconciliationRunner."""
import unittest

from trading_system.reconciliation.runner import ReconciliationRunner


class TestReconRunner(unittest.TestCase):
    def test_run_open_orders_healthy(self):
        r = ReconciliationRunner()
        r.reconciler.apply_event("e1", "o1", "OPEN")
        out = r.run_open_orders({"o1"})
        self.assertEqual(out["trust_score"], "HEALTHY")
        self.assertEqual(out["delta"], 0)

    def test_run_positions(self):
        r = ReconciliationRunner()
        out = r.run_positions({"A": 1.0}, {"A": 1.0})
        self.assertEqual(out["trust_score"], "HEALTHY")
        self.assertEqual(out["drift_count"], 0)

    def test_overall_trust_degraded(self):
        r = ReconciliationRunner()
        r.reconciler.apply_event("e1", "o1", "OPEN")
        r.run_open_orders(set())
        self.assertEqual(r.overall_trust(), "DEGRADED")

    def test_overall_trust_untrusted(self):
        r = ReconciliationRunner()
        r.run_positions({"A": 1.0}, {"A": 10.0})
        self.assertEqual(r.overall_trust(), "UNTRUSTED")


if __name__ == "__main__":
    unittest.main()
