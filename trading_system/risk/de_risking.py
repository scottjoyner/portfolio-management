"""Drawdown-based de-risking ladder for trading.

Provides a graduated exposure reduction policy based on current drawdown,
instead of a single kill switch. Returns a target exposure multiplier
(0.0 = fully flat, 1.0 = full exposure) and a recommended action.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import Enum
from typing import List, Tuple


class DeRiskAction(str, Enum):
    NONE = "NONE"
    REDUCE = "REDUCE"
    FLATTEN = "FLATTEN"
    HALT = "HALT"


@dataclass
class DeRiskDecision:
    exposure_multiplier: float  # 0.0 .. 1.0
    action: DeRiskAction
    reason: str
    tier: int


# (drawdown_threshold_pct, exposure_multiplier, action)
# Thresholds are negative percentages (e.g. -5.0 = 5% drawdown).
DEFAULT_LADDER: List[Tuple[float, float, DeRiskAction]] = [
    (-2.0, 1.0, DeRiskAction.NONE),
    (-5.0, 0.75, DeRiskAction.REDUCE),
    (-10.0, 0.5, DeRiskAction.REDUCE),
    (-15.0, 0.25, DeRiskAction.REDUCE),
    (-20.0, 0.0, DeRiskAction.FLATTEN),
    (-30.0, 0.0, DeRiskAction.HALT),
]


def de_risk(drawdown_pct: float, ladder=None) -> DeRiskDecision:
    """Evaluate drawdown against ladder and return exposure decision.

    drawdown_pct is a negative (or zero) percentage, e.g. -12.5 for 12.5% DD.
    """
    if ladder is None:
        ladder = DEFAULT_LADDER
    ordered = sorted(ladder, key=lambda x: x[0])  # ascending: -30, -20, ..., -2
    crossed = [x for x in ordered if drawdown_pct <= x[0]]
    if crossed:
        chosen = crossed[0]
        tier = ordered.index(chosen)
    else:
        chosen = ordered[-1] if ordered else (0.0, 1.0, DeRiskAction.NONE)
        tier = 0
    thresh, mult, action = chosen
    mult = max(0.0, min(1.0, mult))
    reason = f"drawdown {drawdown_pct:.2f}% -> tier {tier} (threshold {thresh:.1f}%, exposure {mult:.0%})"
    return DeRiskDecision(exposure_multiplier=mult, action=action, reason=reason, tier=tier)


def apply_to_positions(positions: dict, multiplier: float) -> dict:
    """Scale position target sizes by multiplier; return new dict."""
    out = {}
    for k, v in positions.items():
        if isinstance(v, (int, float)):
            out[k] = v * multiplier
        elif isinstance(v, dict):
            new = dict(v)
            if "target_size" in new:
                new["target_size"] = new["target_size"] * multiplier
            if "size" in new:
                new["size"] = new["size"] * multiplier
            out[k] = new
        else:
            out[k] = v
    return out
