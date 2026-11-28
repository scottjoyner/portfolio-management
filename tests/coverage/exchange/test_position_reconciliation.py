"""Tests for position reconciliation in ExchangeStateReconciler."""
import unittest

from core.models.domain import ExchangeTrustScore
from trading_system.exchange.coinbase.reconciliation.service import (
    ExchangeStateReconciler,
    PositionDrift,
)


class TestPositionReconciliation(unittest.IsolatedAsyncioTestCase):
    def test_healthy_when_equal(self):
        r = ExchangeStateReconciler(position_tolerance=1e-6)
        drifts, score = r.reconcile_positions(
            {"BTC-USD": 1.5, "ETH-USD": 2.0},
            {"BTC-USD": 1.5, "ETH-USD": 2.0},
        )
        self.assertEqual(score, ExchangeTrustScore.HEALTHY)
        self.assertTrue(all(d.within_tolerance for d in drifts))
        self.assertEqual(len(drifts), 2)

    def test_degraded_on_small_drift(self):
        r = ExchangeStateReconciler(position_tolerance=1e-6)
        drifts, score = r.reconcile_positions(
            {"BTC-USD": 1.0},
            {"BTC-USD": 1.0 + 2e-6},
        )
        self.assertEqual(score, ExchangeTrustScore.DEGRADED)
        self.assertFalse(drifts[0].within_tolerance)

    def test_untrusted_on_severe_drift(self):
        r = ExchangeStateReconciler(position_tolerance=1e-6)
        drifts, score = r.reconcile_positions(
            {"BTC-USD": 1.0},
            {"BTC-USD": 10.0},
        )
        self.assertEqual(score, ExchangeTrustScore.UNTRUSTED)
        self.assertAlmostEqual(drifts[0].delta, -9.0)

    def test_untrusted_on_three_drifted(self):
        r = ExchangeStateReconciler(position_tolerance=1e-6)
        local = {"A": 1.0, "B": 2.0, "C": 3.0}
        remote = {"A": 1.0 + 1e-4, "B": 2.0 + 1e-4, "C": 3.0 + 1e-4}
        drifts, score = r.reconcile_positions(local, remote)
        self.assertEqual(score, ExchangeTrustScore.UNTRUSTED)

    def test_union_of_products(self):
        r = ExchangeStateReconciler()
        drifts, _ = r.reconcile_positions({"A": 1.0}, {"B": 2.0})
        ids = {d.product_id for d in drifts}
        self.assertEqual(ids, {"A", "B"})

    def test_tolerance_override(self):
        r = ExchangeStateReconciler(position_tolerance=1e-6)
        drifts, score = r.reconcile_positions(
            {"A": 1.0}, {"A": 1.0 + 1e-3}, tolerance=1e-2
        )
        self.assertEqual(score, ExchangeTrustScore.HEALTHY)
        self.assertTrue(drifts[0].within_tolerance)

    def test_snapshot_stored(self):
        r = ExchangeStateReconciler()
        r.reconcile_positions({"A": 1.0}, {"A": 1.0})
        self.assertEqual(len(r.snapshot.position_drifts), 1)


if __name__ == "__main__":
    unittest.main()
