"""Reconciliation runner: wires ExchangeStateReconciler to position sources."""

from __future__ import annotations

from typing import Any, Callable, Dict, Optional

from trading_system.exchange.coinbase.reconciliation.service import ExchangeStateReconciler


class ReconciliationRunner:
    """Runs open-order and position reconciliation and returns a summary."""

    def __init__(self, reconciler: Optional[ExchangeStateReconciler] = None):
        self.reconciler = reconciler or ExchangeStateReconciler()

    def run_open_orders(self, remote_open_orders: set) -> dict:
        score = self.reconciler.reconcile_open_orders(remote_open_orders)
        return {"trust_score": score.value, "delta": len(
            self.reconciler.snapshot.open_orders_local.symmetric_difference(remote_open_orders)
        )}

    def run_positions(self, local: Dict[str, float], remote: Dict[str, float]) -> dict:
        drifts, score = self.reconciler.reconcile_positions(local, remote)
        return {
            "trust_score": score.value,
            "drift_count": sum(1 for d in drifts if not d.within_tolerance),
            "drifts": [d.__dict__ for d in drifts],
        }

    def overall_trust(self) -> str:
        # Combine: if any UNTRUSTED -> UNTRUSTED, else if any DEGRADED -> DEGRADED
        snap = self.reconciler.snapshot
        # position drifts
        pos_untrusted = any(not d.within_tolerance and abs(d.delta) > 5 * self.reconciler.position_tolerance
                            for d in snap.position_drifts)
        pos_drifted = any(not d.within_tolerance for d in snap.position_drifts)
        open_delta = snap.open_orders_local.symmetric_difference(snap.open_orders_remote)
        if pos_untrusted or len(open_delta) >= 5 or snap.unknown_fills >= 2:
            return "UNTRUSTED"
        if pos_drifted or open_delta or snap.duplicate_events:
            return "DEGRADED"
        return "HEALTHY"
