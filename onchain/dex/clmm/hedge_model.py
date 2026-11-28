"""Hedge band computation stubs for CLMM stress testing."""

from __future__ import annotations

from decimal import Decimal


def compute_hedge_band(
    vol_multiplier: Decimal,
    base_band: Decimal,
    risk_multiplier: Decimal,
) -> Decimal:
    """Compute a hedge band width for a given volatility multiplier.

    The band widens with vol and risk. This is a deterministic stub suitable
    for test coverage; production should calibrate against live AMM data.
    """
    return (base_band * vol_multiplier * risk_multiplier).quantize(
        Decimal("0.0001")
    )
