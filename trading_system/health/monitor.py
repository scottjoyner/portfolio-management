"""Integrated trading health monitor combining risk, alerts, and staleness."""

from __future__ import annotations

from typing import Any, Dict, Optional

from trading_system.alerts import AlertManager
from trading_system.alerts_state import build_alert_state
from trading_system.monitoring.feed_staleness import FeedStalenessMonitor
from trading_system.reconciliation.runner import ReconciliationRunner
from trading_system.risk.controller import RiskController


class TradingHealthMonitor:
    def __init__(self, alert_manager: Optional[AlertManager] = None):
        self.risk = RiskController(alert_manager=alert_manager)
        self.feed = FeedStalenessMonitor()
        self.recon = ReconciliationRunner()
        self.alerts = alert_manager or self.risk.alert_manager

    def tick(self, portfolio_value: float, now: Optional[float] = None) -> Dict[str, Any]:
        self.feed.mark_updated(now)
        decision = self.risk.update(portfolio_value, feed_age_s=self.feed.age_s(now))
        recon_trust = self.recon.overall_trust()
        state = build_alert_state(
            kill_switch=decision.action.value == "HALT",
            drawdown_pct=-self.risk.tracker.drawdown_pct * 100.0,
            feed_age_s=self.feed.age_s(now),
            reconciliation_untrusted=(recon_trust == "UNTRUSTED"),
            reconciliation_drift=(recon_trust != "HEALTHY"),
        )
        fired = self.alerts.evaluate(state)
        return {
            "exposure_multiplier": decision.exposure_multiplier,
            "action": decision.action.value,
            "reconciliation_trust": recon_trust,
            "feed_stale": self.feed.is_stale(now),
            "alerts_fired": len(fired),
        }
