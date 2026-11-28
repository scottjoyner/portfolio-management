"""Alert state builder for trading operations."""

from __future__ import annotations

from typing import Any, Dict, Optional


def build_alert_state(
    kill_switch: bool = False,
    drawdown_pct: Optional[float] = None,
    feed_age_s: Optional[float] = None,
    feed_stale_threshold_s: float = 60.0,
    reconciliation_untrusted: bool = False,
    reconciliation_drift: Any = None,
    custom: Optional[list] = None,
    drawdown_thresholds: Optional[dict] = None,
) -> Dict[str, Any]:
    state: Dict[str, Any] = {
        "kill_switch": kill_switch,
        "feed_stale_threshold_s": feed_stale_threshold_s,
    }
    if drawdown_pct is not None:
        state["drawdown_pct"] = drawdown_pct
    if drawdown_thresholds is not None:
        state["drawdown_thresholds"] = drawdown_thresholds
    if feed_age_s is not None:
        state["feed_age_s"] = feed_age_s
    if reconciliation_untrusted:
        state["reconciliation_untrusted"] = True
    if reconciliation_drift is not None:
        state["reconciliation_drift"] = reconciliation_drift
    if custom:
        state["custom"] = custom
    return state
