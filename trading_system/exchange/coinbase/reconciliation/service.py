from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Tuple

from core.models.domain import ExchangeTrustScore


@dataclass
class PositionDrift:
    product_id: str
    local_qty: float
    remote_qty: float
    delta: float
    within_tolerance: bool


@dataclass
class ReconciliationSnapshot:
    open_orders_remote: set[str] = field(default_factory=set)
    open_orders_local: set[str] = field(default_factory=set)
    unknown_fills: int = 0
    duplicate_events: int = 0
    stale_sequence_gaps: int = 0
    position_drifts: List[PositionDrift] = field(default_factory=list)


class ExchangeStateReconciler:
    def __init__(self, position_tolerance: float = 1e-6) -> None:
        self.processed_event_ids: set[str] = set()
        self.submit_keys: set[str] = set()
        self.snapshot = ReconciliationSnapshot()
        self.order_events: dict[str, list[str]] = defaultdict(list)
        self.position_tolerance = position_tolerance

    def register_submit_key(self, submit_key: str) -> bool:
        if submit_key in self.submit_keys:
            return False
        self.submit_keys.add(submit_key)
        return True

    def apply_event(self, event_id: str, order_id: str, event_type: str) -> None:
        if event_id in self.processed_event_ids:
            self.snapshot.duplicate_events += 1
            return
        self.processed_event_ids.add(event_id)
        self.order_events[order_id].append(event_type)
        if event_type == "OPEN":
            self.snapshot.open_orders_local.add(order_id)
        elif event_type in {"FILLED", "CANCELED", "REJECTED"}:
            self.snapshot.open_orders_local.discard(order_id)

    def reconcile_open_orders(self, remote_open_orders: set[str]) -> ExchangeTrustScore:
        self.snapshot.open_orders_remote = remote_open_orders
        delta = self.snapshot.open_orders_local.symmetric_difference(remote_open_orders)
        if len(delta) >= 5 or self.snapshot.unknown_fills >= 2:
            return ExchangeTrustScore.UNTRUSTED
        if delta or self.snapshot.duplicate_events:
            return ExchangeTrustScore.DEGRADED
        return ExchangeTrustScore.HEALTHY

    def record_unknown_fill(self, _fill_id: str) -> None:
        self.snapshot.unknown_fills += 1

    def reconcile_positions(
        self,
        local: Dict[str, float],
        remote: Dict[str, float],
        tolerance: float | None = None,
    ) -> Tuple[List[PositionDrift], ExchangeTrustScore]:
        """Compare local vs remote position quantities.

        Returns the list of per-product drifts and an overall trust score.
        A product is considered drifted when |local - remote| > tolerance
        (default: instance tolerance).  Overall score is UNTRUSTED if any
        drift exceeds 5*tolerance or there are >=3 drifted products,
        DEGRADED if any drift, else HEALTHY.
        """
        tol = tolerance if tolerance is not None else self.position_tolerance
        products = sorted(set(local) | set(remote))
        drifts: List[PositionDrift] = []
        drifted = 0
        severe = 0
        for pid in products:
            lq = float(local.get(pid, 0.0))
            rq = float(remote.get(pid, 0.0))
            delta = lq - rq
            ok = abs(delta) <= tol
            if not ok:
                drifted += 1
                if abs(delta) > 5 * tol:
                    severe += 1
            drifts.append(PositionDrift(pid, lq, rq, delta, ok))
        self.snapshot.position_drifts = drifts
        if severe or drifted >= 3:
            return drifts, ExchangeTrustScore.UNTRUSTED
        if drifted:
            return drifts, ExchangeTrustScore.DEGRADED
        return drifts, ExchangeTrustScore.HEALTHY

    def forensics_export(self) -> dict:
        return {
            "snapshot": self.snapshot.__dict__,
            "order_events": {k: list(v) for k, v in self.order_events.items()},
            "processed_event_count": len(self.processed_event_ids),
        }
