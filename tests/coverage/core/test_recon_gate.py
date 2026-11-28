"""Tests for ReconciliationGate."""
import unittest

from trading_system.reconciliation.runner import ReconciliationRunner
from trading_system.reconciliation.gate import ReconciliationGate


class TestReconGate(unittest.TestCase):
    def test_healthy_no_halt(self):
        r = ReconciliationRunner()
        g = ReconciliationGate(r)
        out = g.check()
        self.assertEqual(out["trust"], "HEALTHY")
        self.assertFalse(out["halt"])

    def test_untrusted_halts(self):
        r = ReconciliationRunner()
        r.run_positions({"A": 1.0}, {"A": 10.0})
        g = ReconciliationGate(r)
        out = g.check()
        self.assertEqual(out["trust"], "UNTRUSTED")
        self.assertTrue(out["halt"])

    def test_degraded_no_halt_by_default(self):
        r = ReconciliationRunner()
        r.reconciler.apply_event("e1", "o1", "OPEN")
        r.run_open_orders(set())
        g = ReconciliationGate(r)
        out = g.check()
        self.assertEqual(out["trust"], "DEGRADED")
        self.assertFalse(out["halt"])

    def test_degraded_halts_if_configured(self):
        r = ReconciliationRunner()
        r.reconciler.apply_event("e1", "o1", "OPEN")
        r.run_open_orders(set())
        g = ReconciliationGate(r, halt_on_degraded=True)
        out = g.check()
        self.assertTrue(out["halt"])


if __name__ == "__main__":
    unittest.main()
