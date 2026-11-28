"""Reconciliation gate for trading loop."""

from __future__ import annotations

from typing import Any, Dict

from trading_system.reconciliation.runner import ReconciliationRunner


class ReconciliationGate:
    def __init__(self, runner: ReconciliationRunner, halt_on_untrusted: bool = True,
                 halt_on_degraded: bool = False):
        self.runner = runner
        self.halt_on_untrusted = halt_on_untrusted
        self.halt_on_degraded = halt_on_degraded

    def check(self) -> Dict[str, Any]:
        trust = self.runner.overall_trust()
        halt = False
        if trust == "UNTRUSTED" and self.halt_on_untrusted:
            halt = True
        if trust == "DEGRADED" and self.halt_on_degraded:
            halt = True
        return {"trust": trust, "halt": halt}
