"""Lightweight alerting for trading operations.

Evaluates simple conditions (kill switch, drawdown, feed staleness,
reconciliation drift) and dispatches alerts through pluggable sinks
(log, webhook, email). Designed to be called from the trading loop or
dashboard on a periodic basis.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Callable, Dict, List, Optional

logger = logging.getLogger("trading_alerts")


class AlertSeverity(str, Enum):
    INFO = "INFO"
    WARNING = "WARNING"
    CRITICAL = "CRITICAL"


@dataclass
class Alert:
    name: str
    severity: AlertSeverity
    message: str
    context: Dict[str, Any] = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "severity": self.severity.value,
            "message": self.message,
            "context": self.context,
            "timestamp": self.timestamp,
        }


# Type for a sink: callable(Alert) -> bool (success)
AlertSink = Callable[[Alert], bool]


class LogSink:
    def __call__(self, alert: Alert) -> bool:
        logger.warning("[%s] %s: %s", alert.severity.value, alert.name, alert.message)
        return True


class AlertManager:
    """Evaluates conditions and dispatches alerts with de-duplication."""

    def __init__(self, sinks: Optional[List[AlertSink]] = None, cooldown_s: float = 300.0):
        self.sinks = sinks if sinks is not None else [LogSink()]
        self.cooldown_s = cooldown_s
        self._last_fired: Dict[str, float] = {}
        self._history: List[Alert] = []

    def _should_fire(self, name: str) -> bool:
        last = self._last_fired.get(name, 0.0)
        return (time.time() - last) >= self.cooldown_s

    def fire(self, alert: Alert) -> bool:
        if not self._should_fire(alert.name):
            return False
        self._last_fired[alert.name] = time.time()
        self._history.append(alert)
        ok = True
        for sink in self.sinks:
            try:
                if not sink(alert):
                    ok = False
            except Exception as e:
                logger.error("Alert sink failed: %s", e)
                ok = False
        return ok

    def evaluate(self, state: Dict[str, Any]) -> List[Alert]:
        """Evaluate a state dict and fire any triggered alerts.

        Supported state keys:
          - kill_switch (bool)
          - drawdown_pct (float): negative percentage, e.g. -12.5
          - drawdown_thresholds (dict): {warning, critical} negative pct
          - feed_age_s (float): seconds since last feed update
          - feed_stale_threshold_s (float)
          - reconciliation_drift (bool or int count)
          - reconciliation_untrusted (bool)
          - custom (list of (name, severity, message, condition_bool))
        """
        fired: List[Alert] = []
        # Kill switch
        if state.get("kill_switch"):
            a = Alert("kill_switch_active", AlertSeverity.CRITICAL,
                      "Kill switch is active — trading halted.")
            if self.fire(a):
                fired.append(a)

        # Drawdown
        dd = state.get("drawdown_pct")
        if dd is not None:
            thresholds = state.get("drawdown_thresholds", {"warning": -5.0, "critical": -10.0})
            if dd <= thresholds.get("critical", -10.0):
                a = Alert("drawdown_critical", AlertSeverity.CRITICAL,
                          f"Drawdown {dd:.2f}% exceeds critical threshold.",
                          {"drawdown_pct": dd})
                if self.fire(a):
                    fired.append(a)
            elif dd <= thresholds.get("warning", -5.0):
                a = Alert("drawdown_warning", AlertSeverity.WARNING,
                          f"Drawdown {dd:.2f}% exceeds warning threshold.",
                          {"drawdown_pct": dd})
                if self.fire(a):
                    fired.append(a)

        # Feed staleness
        feed_age = state.get("feed_age_s")
        threshold = state.get("feed_stale_threshold_s", 60.0)
        if feed_age is not None and feed_age > threshold:
            a = Alert("feed_stale", AlertSeverity.WARNING,
                      f"Market feed stale: {feed_age:.1f}s since last update.",
                      {"feed_age_s": feed_age})
            if self.fire(a):
                fired.append(a)

        # Reconciliation drift
        if state.get("reconciliation_untrusted"):
            a = Alert("reconciliation_untrusted", AlertSeverity.CRITICAL,
                      "Reconciliation reports UNTRUSTED state — positions may be out of sync.",
                      {"drift": state.get("reconciliation_drift")})
            if self.fire(a):
                fired.append(a)
        elif state.get("reconciliation_drift"):
            drift = state.get("reconciliation_drift")
            a = Alert("reconciliation_drift", AlertSeverity.WARNING,
                      f"Reconciliation drift detected: {drift}.",
                      {"drift": drift})
            if self.fire(a):
                fired.append(a)

        # Custom rules
        for name, sev, msg, cond in state.get("custom", []):
            if cond:
                a = Alert(name, AlertSeverity(sev), msg)
                if self.fire(a):
                    fired.append(a)

        return fired

    @property
    def history(self) -> List[Alert]:
        return list(self._history)

    def reset_cooldowns(self) -> None:
        self._last_fired.clear()
