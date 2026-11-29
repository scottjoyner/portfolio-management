"""Hermetic unit tests for the pure risk helpers in scripts/hermes_portfolio.py.

This module is the Phase-11 BTC-correlation / concentration risk helper. It is
not covered by the earlier quality_c or hermes_mtf test bursts. All candle and
ledger inputs are in-memory: the two I/O-adjacent hooks (``_candles`` and
``load_ledger``) are monkeypatched, so no network, credentials or live data
files are involved. A paranoid ``load_ledger`` that raises is used to prove the
early-return / explicit-argument paths never touch operator state.
"""

from __future__ import annotations

import pytest

import scripts.hermes_portfolio as hp


# --------------------------------------------------------------------------- #
# helpers
# --------------------------------------------------------------------------- #

def _closes_from_returns(returns: list[float], start: float = 100.0) -> list[float]:
    closes = [start]
    for r in returns:
        closes.append(closes[-1] * (1 + r))
    return closes


def _candles(closes: list[float]) -> list[dict]:
    return [{"close": c} for c in closes]


def _no_ledger(*args, **kwargs):
    raise AssertionError("load_ledger must not be called by these helpers")


RETURNS = [0.01, -0.02, 0.03, -0.01, 0.02, 0.005, -0.015, 0.025, 0.01, -0.005]


# --------------------------------------------------------------------------- #
# _log_returns
# --------------------------------------------------------------------------- #

def test_log_returns_are_simple_close_to_close_changes():
    assert hp._log_returns(_candles([100, 110, 99])) == pytest.approx([0.1, -0.1])


def test_log_returns_drop_missing_and_falsy_closes():
    candles = [
        {"close": 100},
        {"volume": 5},       # no close -> dropped
        {"close": 110},
        {"close": 0},        # falsy -> dropped
        {"close": 99},
    ]
    assert hp._log_returns(candles) == pytest.approx([0.1, -0.1])


def test_log_returns_warmup_and_nonpositive_previous_close():
    assert hp._log_returns([]) == []
    assert hp._log_returns([{"close": 100}]) == []
    # previous close is negative -> the i>0 step is skipped
    assert hp._log_returns([{"close": -5}, {"close": 10}]) == []


# --------------------------------------------------------------------------- #
# correlation_to_btc (with the _candles I/O hook stubbed)
# --------------------------------------------------------------------------- #

def _feed(monkeypatch, asset_closes, btc_closes):
    """Route _candles to in-memory series and record the (product, hours) calls."""
    calls = []

    def fake_candles(client, product_id, hours, granularity="1h"):
        calls.append((product_id, hours))
        return _candles(asset_closes if product_id == "SOL-USD" else btc_closes)

    monkeypatch.setattr(hp, "_candles", fake_candles)
    return calls


@pytest.mark.network_block
def test_correlation_to_btc_is_one_for_identical_return_series(monkeypatch):
    closes = _closes_from_returns(RETURNS)
    calls = _feed(monkeypatch, closes, closes)
    got = hp.correlation_to_btc("SOL-USD", object(), window_h=72)
    assert got == pytest.approx(1.0, abs=1e-9)
    assert calls == [("SOL-USD", 72), ("BTC-USD", 72)]


@pytest.mark.network_block
def test_correlation_to_btc_is_minus_one_for_inverse_series(monkeypatch):
    a = _closes_from_returns(RETURNS)
    b = _closes_from_returns([-r for r in RETURNS], start=250.0)
    _feed(monkeypatch, a, b)
    assert hp.correlation_to_btc("SOL-USD", object()) == pytest.approx(-1.0, abs=1e-9)


@pytest.mark.network_block
def test_correlation_to_btc_uses_only_the_last_n_returns(monkeypatch):
    # The first five asset returns are anti-correlated; the last ten match BTC.
    # Truncation to n=10 must drop the early segment and yield ~+1.
    asset_returns = [-0.05, 0.04, -0.03, 0.02, -0.01] + RETURNS
    _feed(monkeypatch, _closes_from_returns(asset_returns), _closes_from_returns(RETURNS))
    assert hp.correlation_to_btc("SOL-USD", object()) == pytest.approx(1.0, abs=1e-9)


@pytest.mark.network_block
@pytest.mark.parametrize(
    "asset_closes, btc_closes",
    [
        (_closes_from_returns(RETURNS[:9]), _closes_from_returns(RETURNS)),
        # Exact geometric series -> each return is exactly 1.0 -> va == 0.
        ([100 * (2 ** i) for i in range(13)], _closes_from_returns(RETURNS)),
        # Flat BTC closes -> each return is exactly 0.0 -> vb == 0.
        (_closes_from_returns(RETURNS), [100.0] * 13),
    ],
)
def test_correlation_to_btc_returns_zero_for_thin_or_flat_series(
    monkeypatch, asset_closes, btc_closes
):
    _feed(monkeypatch, asset_closes, btc_closes)
    assert hp.correlation_to_btc("SOL-USD", object()) == 0.0


# --------------------------------------------------------------------------- #
# concentration
# --------------------------------------------------------------------------- #

_LEDGER = {"positions": {
    "ETH-USD": {"base": 2.0, "cost_basis": 1000.0},        # long, r >= threshold
    "SHORT:SOL-USD": {"base": 3.0, "entry_price": 50.0},   # short, |r| >= threshold
    "LINK-USD": {"base": 5.0, "cost_basis": -200.0},       # long, abs() of negative basis
    "IOTX-USD": {"base": 4.0, "cost_basis": 900.0},        # uncorrelated -> excluded
    "ZEC-USD": {"base": 1e-13, "cost_basis": 500.0},       # dust base -> excluded
}}
_CORR = {
    "ETH-USD": 0.8, "SOL-USD": -0.7, "LINK-USD": 0.6,
    "IOTX-USD": 0.1, "ZEC-USD": 0.9,
}


def test_concentration_empty_book_is_zero():
    assert hp.concentration({"positions": {}}, {}) == {
        "long_correlated": 0.0,
        "short_correlated": 0.0,
        "total_correlated": 0.0,
    }


def test_concentration_splits_long_short_and_filters_dust_and_uncorrelated(monkeypatch):
    monkeypatch.setattr(hp, "load_ledger", _no_ledger)
    assert hp.concentration(_LEDGER, _CORR) == {
        "long_correlated": 1200.0,
        "short_correlated": 150.0,
        "total_correlated": 1350.0,
    }


def test_concentration_threshold_boundary_is_inclusive(monkeypatch):
    monkeypatch.setattr(hp, "load_ledger", _no_ledger)
    at_threshold = {"positions": {"X-USD": {"base": 1.0, "cost_basis": 10.0}}}
    assert hp.concentration(at_threshold, {"X-USD": 0.5})["total_correlated"] == 10.0
    below = {"X-USD": 0.4999}
    assert hp.concentration(at_threshold, below)["total_correlated"] == 0.0


# --------------------------------------------------------------------------- #
# exposure_ok
# --------------------------------------------------------------------------- #

def test_exposure_ok_bypasses_gate_for_uncorrelated_asset_without_loading_ledger(monkeypatch):
    monkeypatch.setattr(hp, "load_ledger", _no_ledger)
    assert hp.exposure_ok("IOTX-USD", "BUY", 1e9, {"IOTX-USD": 0.2}, led=None) == (
        True,
        "not_btc_correlated",
    )


def test_exposure_ok_allows_correlated_entry_within_cap(monkeypatch):
    monkeypatch.setattr(hp, "load_ledger", _no_ledger)
    assert hp.exposure_ok("ETH-USD", "BUY", 500, _CORR, led=_LEDGER, cap=2000) == (
        True,
        "ok",
    )


def test_exposure_ok_rejects_long_that_breaches_cap(monkeypatch):
    monkeypatch.setattr(hp, "load_ledger", _no_ledger)
    assert hp.exposure_ok("ETH-USD", "BUY", 900, _CORR, led=_LEDGER, cap=2000) == (
        False,
        "corr_cap:1200+900>2000",
    )


@pytest.mark.parametrize("side", ["SHORT_OPEN", "SELL"])
def test_exposure_ok_buckets_short_sides_against_short_exposure(monkeypatch, side):
    monkeypatch.setattr(hp, "load_ledger", _no_ledger)
    assert hp.exposure_ok("SOL-USD", side, 1900, _CORR, led=_LEDGER, cap=2000) == (
        False,
        "corr_cap:150+1900>2000",
    )
