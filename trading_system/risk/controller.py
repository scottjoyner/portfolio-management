"""Integrated risk controller combining drawdown, de-risking, and alerts."""

from __future__ import annotations

from typing import Any, Dict, Optional

from trading_system.alerts import AlertManager
from trading_system.alerts_state import build_alert_state
from trading_system.risk.de_risking import de_risk, DeRiskDecision
from trading_system.risk.drawdown import DrawdownTracker


class RiskController:
    """Combines drawdown tracking, de-risking ladder, and alerting."""

    def __init__(self, alert_manager: Optional[AlertManager] = None,
                 halt_threshold: float = 0.2):
        self.tracker = DrawdownTracker(halt_threshold=halt_threshold)
        self.alert_manager = alert_manager or AlertManager(sinks=[])
        self.last_decision: Optional[DeRiskDecision] = None

    def update(self, portfolio_value: float, feed_age_s: Optional[float] = None) -> DeRiskDecision:
        self.tracker.update(portfolio_value)
        dd_pct = -self.tracker.drawdown_pct * 100.0
        decision = de_risk(dd_pct)
        self.last_decision = decision
        state = build_alert_state(
            kill_switch=decision.action.value == "HALT",
            drawdown_pct=dd_pct,
            feed_age_s=feed_age_s,
        )
        self.alert_manager.evaluate(state)
        return decision

    def is_halted(self) -> bool:
        return self.tracker.halted
