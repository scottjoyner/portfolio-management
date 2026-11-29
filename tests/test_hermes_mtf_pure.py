"""Hermetic unit tests for the pure helpers in scripts/hermes_mtf.py.

The module is imported directly from ``scripts/`` (the same pattern used by the
other hermes helper tests). All candle/vote inputs are in-memory and the two
I/O-adjacent hooks (``_candles``/``_regime_on_tf``) are monkeypatched, so no
network, credentials, data files or live API clients are involved.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import hermes_mtf as mtf  # noqa: E402


# --------------------------------------------------------------------------- #
# _realized_vol / vol_regime
# --------------------------------------------------------------------------- #

def test_realized_vol_is_zero_for_flat_or_too_few_closes():
    assert mtf._realized_vol([{"close": 100}] * 30) == 0.0
    assert mtf._realized_vol([{"close": 100}, {"close": 110}]) == 0.0
    assert mtf._realized_vol([]) == 0.0


def test_realized_vol_is_stdev_of_absolute_close_to_close_returns():
    # returns: +0.2, -0.1 -> abs [0.2, 0.1] -> mean 0.15, sd 0.05
    candles = [{"close": 100}, {"close": 120}, {"close": 108}]
    assert mtf._realized_vol(candles) == pytest.approx(0.05)


@pytest.mark.parametrize(
    "sd, bucket, stand_down",
    [
        (0.0, "UNKNOWN", False),
        (0.005, "LOW", False),
        (0.010, "NORMAL", False),
        (0.0219, "NORMAL", False),
        (0.022, "HIGH", False),
        (0.0399, "HIGH", False),
        (0.040, "EXTREME", True),
        (0.10, "EXTREME", True),
    ],
)
def test_vol_regime_buckets_sd_and_flags_extreme(monkeypatch, sd, bucket, stand_down):
    monkeypatch.setattr(mtf, "_realized_vol", lambda candles, n=20: sd)
    result = mtf.vol_regime([{"close": 1}], n=5)
    assert result == {
        "bucket": bucket,
        "sd": round(sd, 5),
        "stand_down": stand_down,
    }


# --------------------------------------------------------------------------- #
# _weighted_regime
# --------------------------------------------------------------------------- #

def test_weighted_regime_weights_daily_over_hourly():
    votes = {3600: "TREND_UP", 14400: "TREND_DOWN", 86400: "TREND_DOWN"}
    # TREND_DOWN = 2 + 3 = 5 of total weight 6 -> 0.833
    assert mtf._weighted_regime(votes, [3600, 14400, 86400]) == ("TREND_DOWN", 0.833)


def test_weighted_regime_gives_low_agreement_on_split_vote():
    votes = {3600: "TREND_UP", 14400: "UNKNOWN", 86400: "UNKNOWN"}
    assert mtf._weighted_regime(votes, [3600, 14400, 86400]) == ("TREND_UP", 0.167)


def test_weighted_regime_ignores_unknown_votes_when_ranking():
    votes = {3600: "CRISIS", 14400: "TREND_UP", 86400: "TREND_UP"}
    assert mtf._weighted_regime(votes, [3600, 14400, 86400]) == ("TREND_UP", 0.833)


def test_weighted_regime_yields_zero_agreement_when_everything_unknown():
    votes = {3600: "UNKNOWN", 14400: "UNKNOWN", 86400: "UNKNOWN"}
    regime, agreement = mtf._weighted_regime(votes, [3600, 14400, 86400])
    assert agreement == 0.0
    assert regime != "UNKNOWN"


# --------------------------------------------------------------------------- #
# conviction
# --------------------------------------------------------------------------- #

def test_conviction_scales_with_momentum_and_caps_at_one():
    assert mtf.conviction(0.0, "NORMAL") == 0.0
    assert mtf.conviction(0.01, "NORMAL") == 0.5
    assert mtf.conviction(0.02, "NORMAL") == 1.0
    assert mtf.conviction(0.05, "NORMAL") == 1.0


@pytest.mark.parametrize(
    "bucket, expected",
    [
        ("LOW", 0.525),
        ("NORMAL", 0.5),
        ("HIGH", 0.35),
        ("EXTREME", 0.0),
        ("UNKNOWN", 0.425),
        ("SOMETHING_ELSE", 0.425),
    ],
)
def test_conviction_applies_volatility_multiplier(bucket, expected):
    assert mtf.conviction(0.01, bucket) == expected


# --------------------------------------------------------------------------- #
# multi_timeframe_regime (with I/O stubbed)
# --------------------------------------------------------------------------- #

def _regime_map(monkeypatch, votes):
    monkeypatch.setattr(mtf, "_regime_on_tf", lambda product, client, tf: votes[tf])


def test_multi_timeframe_hard_crisis_on_reliable_timeframe(monkeypatch):
    _regime_map(monkeypatch, {3600: "TREND_UP", 14400: "CRISIS", 86400: "TREND_UP"})
    result = mtf.multi_timeframe_regime("BTC-USD", object())
    assert result["regime"] == "CRISIS"
    assert result["agree"] is False
    assert result["agreement"] == 0.0
    assert result["weighted_fallback"] is False
    assert result["reason"] == "hard_crisis_on_reliable_tf"
    assert result["n_tf"] == 3
    assert result["votes"] == {"TREND_UP": 2, "CRISIS": 1}
    assert result["detail"] == {3600: "TREND_UP", 14400: "CRISIS", 86400: "TREND_UP"}


def test_multi_timeframe_ignores_crisis_on_noisy_1h(monkeypatch):
    _regime_map(monkeypatch, {3600: "CRISIS", 14400: "TREND_UP", 86400: "TREND_UP"})
    result = mtf.multi_timeframe_regime("BTC-USD", object())
    assert result["regime"] == "TREND_UP"
    assert result["agreement"] == 0.833
    assert result["agree"] is True
    assert result["weighted_fallback"] is False


def test_multi_timeframe_split_vote_falls_back_with_low_agreement(monkeypatch):
    _regime_map(monkeypatch, {3600: "TREND_UP", 14400: "TREND_DOWN", 86400: "UNKNOWN"})
    result = mtf.multi_timeframe_regime("BTC-USD", object())
    assert result["regime"] == "TREND_DOWN"
    assert result["agreement"] == 0.333
    assert result["agree"] is False
    assert result["weighted_fallback"] is True


def test_multi_timeframe_all_unknown_stands_down_as_mixed(monkeypatch):
    _regime_map(monkeypatch, {3600: "UNKNOWN", 14400: "UNKNOWN", 86400: "UNKNOWN"})
    result = mtf.multi_timeframe_regime("BTC-USD", object())
    assert result["regime"] == "MIXED"
    assert result["agreement"] == 0.0
    assert result["agree"] is False


def test_multi_timeframe_clean_agreement_and_custom_timeframes(monkeypatch):
    _regime_map(monkeypatch, {3600: "TREND_UP"})
    result = mtf.multi_timeframe_regime("BTC-USD", object(), timeframes=[3600])
    assert result["regime"] == "TREND_UP"
    assert result["agreement"] == 1.0
    assert result["agree"] is True
    assert result["n_tf"] == 1
    assert result["weighted_fallback"] is False


def test_regime_on_tf_returns_unknown_when_candle_fetch_fails(monkeypatch):
    def boom(*args, **kwargs):
        raise RuntimeError("network must not be used")

    monkeypatch.setattr(mtf, "_candles", boom)
    assert mtf._regime_on_tf("BTC-USD", object(), 3600) == "UNKNOWN"
