"""Correlation-aware position sizing.

Reduces new position size when the candidate is highly correlated with
existing holdings, to avoid concentrating risk.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional


@dataclass
class SizingDecision:
    base_size: float
    adjusted_size: float
    multiplier: float
    max_correlation: float
    reason: str


def correlation_multiplier(
    correlations: List[float],
    threshold: float = 0.7,
    max_penalty: float = 0.5,
) -> float:
    """Return a size multiplier (0..1) based on max correlation.

    If max |corr| <= threshold: 1.0 (no penalty).
    If max |corr| >= 1.0: 1 - max_penalty.
    Linearly interpolates between.
    """
    if not correlations:
        return 1.0
    max_abs = max(abs(c) for c in correlations)
    if max_abs <= threshold:
        return 1.0
    if max_abs >= 1.0:
        return 1.0 - max_penalty
    # linear
    span = 1.0 - threshold
    frac = (max_abs - threshold) / span
    return 1.0 - max_penalty * frac


def size_position(
    base_size: float,
    correlations_with_existing: List[float],
    threshold: float = 0.7,
    max_penalty: float = 0.5,
    min_size: float = 0.0,
) -> SizingDecision:
    mult = correlation_multiplier(correlations_with_existing, threshold, max_penalty)
    adjusted = base_size * mult
    if adjusted < min_size:
        adjusted = 0.0
        mult = 0.0
    max_corr = max((abs(c) for c in correlations_with_existing), default=0.0)
    if mult >= 1.0 - 1e-9:
        reason = "no correlation penalty"
    elif mult <= 0.0:
        reason = f"correlation {max_corr:.2f} too high; position skipped"
    else:
        reason = f"correlation {max_corr:.2f} reduced size by {(1-mult)*100:.0f}%"
    return SizingDecision(base_size=base_size, adjusted_size=adjusted, multiplier=mult,
                          max_correlation=max_corr, reason=reason)
