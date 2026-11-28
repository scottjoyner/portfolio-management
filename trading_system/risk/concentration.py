"""Concentration limits for portfolio positions.

Checks per-symbol and per-sector exposure against configured caps and
returns trim suggestions.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, List, Optional


@dataclass
class ConcentrationViolation:
    key: str
    kind: str  # 'symbol' or 'sector'
    current_pct: float
    cap_pct: float
    excess_value: float
    suggested_trim: float


def check_concentration(
    positions: Dict[str, float],
    total_value: float,
    symbol_caps: Optional[Dict[str, float]] = None,
    sector_map: Optional[Dict[str, str]] = None,
    default_symbol_cap_pct: float = 0.25,
    sector_cap_pct: float = 0.40,
) -> List[ConcentrationViolation]:
    """Return list of concentration violations.

    positions: symbol -> market value (USD).
    symbol_caps: optional per-symbol cap as fraction of total (overrides default).
    sector_map: symbol -> sector name.
    """
    if total_value <= 0:
        return []
    violations: List[ConcentrationViolation] = []
    # Per-symbol
    for sym, val in positions.items():
        cap = (symbol_caps or {}).get(sym, default_symbol_cap_pct)
        pct = val / total_value
        if pct > cap + 1e-12:
            excess = val - cap * total_value
            violations.append(ConcentrationViolation(
                key=sym, kind="symbol", current_pct=pct, cap_pct=cap,
                excess_value=excess, suggested_trim=excess,
            ))
    # Per-sector
    if sector_map:
        sector_values: Dict[str, float] = {}
        for sym, val in positions.items():
            sec = sector_map.get(sym, "unknown")
            sector_values[sec] = sector_values.get(sec, 0.0) + val
        for sec, val in sector_values.items():
            pct = val / total_value
            if pct > sector_cap_pct + 1e-12:
                excess = val - sector_cap_pct * total_value
                violations.append(ConcentrationViolation(
                    key=sec, kind="sector", current_pct=pct, cap_pct=sector_cap_pct,
                    excess_value=excess, suggested_trim=excess,
                ))
    return violations
