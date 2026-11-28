"""Composite position sizer combining de-risking, correlation, and concentration."""

from __future__ import annotations

from dataclasses import dataclass
from typing import List, Optional

from trading_system.risk.de_risking import de_risk
from trading_system.sizing.correlation import size_position as corr_size


@dataclass
class SizeResult:
    base_size: float
    final_size: float
    exposure_multiplier: float
    correlation_multiplier: float
    concentration_ok: bool
    reason: str


def size_with_risk(
    base_size: float,
    drawdown_pct: float,
    correlations: Optional[List[float]] = None,
    concentration_violation: bool = False,
    min_size: float = 0.0,
) -> SizeResult:
    dd = de_risk(drawdown_pct)
    exposure_mult = dd.exposure_multiplier
    corr = corr_size(base_size * exposure_mult, correlations or [], min_size=0.0)
    corr_mult = corr.multiplier
    final = corr.adjusted_size
    if concentration_violation:
        final = 0.0
        reason = "concentration limit exceeded; skipped"
    elif final == 0.0 and corr_mult == 0.0 and correlations:
        reason = corr.reason
    elif exposure_mult < 1.0:
        reason = f"de-risked to {exposure_mult:.0%}: {dd.reason}"
    else:
        reason = "full size"
    if final < min_size and final > 0:
        final = 0.0
    return SizeResult(
        base_size=base_size,
        final_size=final,
        exposure_multiplier=exposure_mult,
        correlation_multiplier=corr_mult,
        concentration_ok=not concentration_violation,
        reason=reason,
    )
