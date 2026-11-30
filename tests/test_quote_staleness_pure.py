"""Hermetic, exact-value tests for the feed-quote staleness helper.

Targets ``trading_system.onchain.simulation.quote_refresh.quote_stale`` --
a pure age-vs-threshold predicate that was not part of the earlier
quality_c / hermes_mtf / hermes_portfolio / ensemble / risk-math /
risk-parity / slippage / state-machine / notification / paper-ledger /
approval-TTL / confidence / risk-limits / signal-aggregator bursts.

No clock, socket, credentials or data file is read: every assertion calls the
predicate with explicit ages/thresholds and checks an exact boolean. Every test
is marked ``network_block`` so a forgotten I/O dependency fails fast.
"""

from __future__ import annotations

import pytest

from trading_system.onchain.simulation.quote_refresh import quote_stale


pytestmark = pytest.mark.network_block

DEFAULT_MAX = 3_000  # module default age budget, in ms


def test_fresh_below_default_threshold():
    assert quote_stale(0) is False
    assert quote_stale(1) is False
    assert quote_stale(DEFAULT_MAX - 1) is False


def test_exact_threshold_is_still_fresh():
    # Strict > comparison: age == max_age_ms is NOT stale.
    assert quote_stale(DEFAULT_MAX) is False
    assert quote_stale(DEFAULT_MAX + 1) is True


def test_well_past_threshold_is_stale():
    assert quote_stale(DEFAULT_MAX + 1) is True
    assert quote_stale(10 * DEFAULT_MAX) is True


def test_custom_threshold_is_respected():
    assert quote_stale(100, max_age_ms=50) is True
    assert quote_stale(51, max_age_ms=50) is True
    assert quote_stale(50, max_age_ms=50) is False
    assert quote_stale(49, max_age_ms=50) is False


def test_zero_threshold():
    # With a zero budget only age <= 0 is fresh.
    assert quote_stale(0, max_age_ms=0) is False
    assert quote_stale(1, max_age_ms=0) is True
    assert quote_stale(-1, max_age_ms=0) is False


def test_negative_and_fractional_ages():
    # Values pass straight through the numeric comparison.
    assert quote_stale(-1) is False
    assert quote_stale(-1, max_age_ms=-10) is True  # -1 > -10
    assert quote_stale(0.5, max_age_ms=0.25) is True
    assert quote_stale(0.5, max_age_ms=1.0) is False
