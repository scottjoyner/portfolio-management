"""Hermetic unit tests for the pure signal-aggregation helpers in
``scripts/backtest_framework/ensemble.py``.

This module operationalises the "multiple independent strategies agreeing"
hypothesis for backtests: it groups per-strategy verdicts by independence group
and symbol, then computes a per-symbol consensus. It was not covered by the
earlier quality_c / hermes_mtf / hermes_portfolio test bursts.

The module is loaded by file path with a tiny stub ``confidence_matrix`` injected
into ``sys.modules`` first. That keeps the import from pulling in
``strategy_engine``, rust native extensions, data files or any network/credential
path. All verdict inputs are in-memory dicts and the group/boost maps are
monkeypatched per test, so results depend only on the inputs below.
"""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pytest

_MODULE_PATH = (
    Path(__file__).resolve().parents[1]
    / "scripts"
    / "backtest_framework"
    / "ensemble.py"
)


@pytest.fixture(scope="module")
def ensemble():
    """Load ensemble.py against a stubbed confidence_matrix (no real deps)."""
    stub = types.ModuleType("confidence_matrix")
    stub.STRATEGY_GROUP = {}
    stub.CLASS_BOOST = {}
    saved = sys.modules.get("confidence_matrix")
    sys.modules["confidence_matrix"] = stub
    spec = importlib.util.spec_from_file_location(
        "ensemble_signal_aggregation_pure", _MODULE_PATH
    )
    mod = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(mod)
        yield mod
    finally:
        if saved is None:
            sys.modules.pop("confidence_matrix", None)
        else:
            sys.modules["confidence_matrix"] = saved


GROUPS = {
    "ema_cross": "trend",
    "macd": "trend",
    "rsi_revert": "momentum",
    "zscore_revert": "momentum",
    "cvd_flow": "order_flow",
}
BOOSTS = {
    "growth": {"trend": 2.0, "momentum": 0.5, "order_flow": 1.0},
    "safe": {"trend": 1.0},
}


@pytest.fixture(autouse=True)
def _deterministic_maps(ensemble, monkeypatch):
    """Pin independence groups and asset-class boosts for every test."""
    monkeypatch.setattr(ensemble, "STRATEGY_GROUP", dict(GROUPS))
    monkeypatch.setattr(
        ensemble, "CLASS_BOOST", {k: dict(v) for k, v in BOOSTS.items()}
    )


def _verdict(strategy, currency, passed, sharpe):
    return {
        "strategy": strategy,
        "currency": currency,
        "passed": passed,
        "sharpe": sharpe,
    }


# --------------------------------------------------------------------------- #
# _group_of
# --------------------------------------------------------------------------- #

def test_group_of_known_strategy_uses_independence_map(ensemble):
    assert ensemble._group_of("ema_cross") == "trend"
    assert ensemble._group_of("cvd_flow") == "order_flow"


def test_group_of_unknown_strategy_falls_back_to_other(ensemble):
    assert ensemble._group_of("a_strategy_nobody_mapped") == "other"


# --------------------------------------------------------------------------- #
# ensemble_consensus
# --------------------------------------------------------------------------- #

def test_ensemble_consensus_empty_results(ensemble):
    assert ensemble.ensemble_consensus({}) == {}


def test_ensemble_consensus_groups_by_currency_and_counts_only_passing(ensemble):
    results = {
        "ema_cross/BTC": _verdict("ema_cross", "BTC", True, 0.8),
        "rsi_revert/BTC": _verdict("rsi_revert", "BTC", True, 0.6),
        "macd/BTC": _verdict("macd", "BTC", True, 0.4),  # same group as ema_cross
        "noise/BTC": _verdict("cvd_flow", "BTC", False, 9.9),
        "ema_cross/ETH": _verdict("ema_cross", "ETH", True, 0.5),
        "macd/SOL": _verdict("macd", "SOL", False, 0.7),
    }
    out = ensemble.ensemble_consensus(results)

    assert set(out) == {"BTC", "ETH", "SOL"}
    btc = out["BTC"]
    assert btc["currency"] == "BTC"
    assert btc["passing_groups"] == ["momentum", "trend"]
    assert btc["n_passing_groups"] == 2
    assert btc["n_passing_strategies"] == 3
    assert btc["consensus"] is True
    assert btc["min_groups"] == ensemble.DEFAULT_MIN_GROUPS == 2

    assert out["ETH"]["n_passing_groups"] == 1
    assert out["ETH"]["consensus"] is False
    assert out["SOL"]["n_passing_strategies"] == 0
    assert out["SOL"]["passing_groups"] == []
    assert out["SOL"]["ensemble_sharpe"] == 0.0


def test_ensemble_consensus_respects_min_groups_threshold(ensemble):
    results = {
        "ema_cross/BTC": _verdict("ema_cross", "BTC", True, 0.8),
        "rsi_revert/BTC": _verdict("rsi_revert", "BTC", True, 0.6),
        "macd/ETH": _verdict("macd", "ETH", True, 0.3),
    }
    default = ensemble.ensemble_consensus(results)
    assert default["BTC"]["consensus"] is True
    assert default["ETH"]["consensus"] is False

    lenient = ensemble.ensemble_consensus(results, min_groups=1)
    assert lenient["BTC"]["consensus"] is True
    assert lenient["ETH"]["consensus"] is True
    assert lenient["ETH"]["min_groups"] == 1

    strict = ensemble.ensemble_consensus(results, min_groups=3)
    assert strict["BTC"]["consensus"] is False
    assert strict["ETH"]["consensus"] is False


def test_ensemble_consensus_keeps_best_sharpe_per_group(ensemble):
    results = {
        "ema_cross/BTC": _verdict("ema_cross", "BTC", True, 0.3),
        "macd/BTC": _verdict("macd", "BTC", True, 0.8),  # same group, better
    }
    out = ensemble.ensemble_consensus(results, asset_class="growth")
    # trend boost is 2.0 and the best sharpe (0.8) wins -> 1.6
    assert out["BTC"]["ensemble_sharpe"] == pytest.approx(1.6)
    assert out["BTC"]["passing_groups"] == ["trend"]
    assert out["BTC"]["n_passing_strategies"] == 2


def test_ensemble_consensus_applies_asset_class_boosts(ensemble):
    results = {
        "ema_cross/BTC": _verdict("ema_cross", "BTC", True, 1.0),
        "rsi_revert/BTC": _verdict("rsi_revert", "BTC", True, 1.0),
    }
    growth = ensemble.ensemble_consensus(results, asset_class="growth")
    # trend 1.0*2.0 + momentum 1.0*0.5
    assert growth["BTC"]["ensemble_sharpe"] == pytest.approx(2.5)

    safe = ensemble.ensemble_consensus(results, asset_class="safe")
    # safe maps only trend -> 1.0; momentum has no entry -> default weight 1.0
    assert safe["BTC"]["ensemble_sharpe"] == pytest.approx(2.0)


def test_ensemble_consensus_unknown_asset_class_defaults_weight_to_one(ensemble):
    results = {
        "ema_cross/BTC": _verdict("ema_cross", "BTC", True, 0.7),
        "rsi_revert/BTC": _verdict("rsi_revert", "BTC", True, 0.4),
    }
    out = ensemble.ensemble_consensus(results, asset_class="no_such_class")
    assert out["BTC"]["ensemble_sharpe"] == pytest.approx(1.1)


def test_ensemble_consensus_unknown_group_defaults_weight_to_one(ensemble):
    results = {
        "unmapped/BTC": _verdict("unmapped", "BTC", True, 0.75),
    }
    out = ensemble.ensemble_consensus(results, asset_class="growth")
    assert out["BTC"]["passing_groups"] == ["other"]
    assert out["BTC"]["ensemble_sharpe"] == pytest.approx(0.75)


def test_ensemble_consensus_negative_sharpe_clamped_but_group_still_counts(ensemble):
    results = {
        "ema_cross/BTC": _verdict("ema_cross", "BTC", True, -1.5),
    }
    out = ensemble.ensemble_consensus(results, min_groups=1)
    assert out["BTC"]["ensemble_sharpe"] == 0.0
    assert out["BTC"]["n_passing_groups"] == 1
    assert out["BTC"]["consensus"] is True


def test_ensemble_consensus_rounds_sharpe_to_four_decimals(ensemble):
    results = {
        "ema_cross/BTC": _verdict("ema_cross", "BTC", True, 0.123456),
    }
    out = ensemble.ensemble_consensus(results, asset_class="no_such_class")
    assert out["BTC"]["ensemble_sharpe"] == 0.1235


# --------------------------------------------------------------------------- #
# ensemble_summary
# --------------------------------------------------------------------------- #

def test_ensemble_summary_empty(ensemble):
    assert ensemble.ensemble_summary({}) == {
        "n_symbols": 0,
        "consensus_coverage": 0.0,
        "n_consensus": 0,
        "mean_ensemble_sharpe": 0.0,
        "best_symbol": None,
        "best_ensemble_sharpe": 0.0,
        "consensus_symbols": [],
    }


def test_ensemble_summary_aggregates_across_symbols(ensemble):
    consensus = {
        "BTC": {"currency": "BTC", "consensus": True, "ensemble_sharpe": 1.5},
        "ETH": {"currency": "ETH", "consensus": False, "ensemble_sharpe": 0.5},
    }
    out = ensemble.ensemble_summary(consensus)
    assert out["n_symbols"] == 2
    assert out["n_consensus"] == 1
    assert out["consensus_coverage"] == pytest.approx(0.5)
    assert out["mean_ensemble_sharpe"] == pytest.approx(1.0)
    assert out["best_symbol"] == "BTC"
    assert out["best_ensemble_sharpe"] == pytest.approx(1.5)
    assert out["consensus_symbols"] == ["BTC"]


def test_ensemble_summary_best_symbol_ignores_consensus_flag(ensemble):
    consensus = {
        "BTC": {"currency": "BTC", "consensus": True, "ensemble_sharpe": 0.1},
        "ETH": {"currency": "ETH", "consensus": False, "ensemble_sharpe": 2.0},
    }
    out = ensemble.ensemble_summary(consensus)
    assert out["best_symbol"] == "ETH"
    assert out["consensus_symbols"] == ["BTC"]


def test_consensus_and_summary_compose(ensemble):
    results = {
        "ema_cross/BTC": _verdict("ema_cross", "BTC", True, 0.9),
        "rsi_revert/BTC": _verdict("rsi_revert", "BTC", True, 0.6),
        "ema_cross/ETH": _verdict("ema_cross", "ETH", True, 0.2),
    }
    summary = ensemble.ensemble_summary(ensemble.ensemble_consensus(results))
    assert summary["n_symbols"] == 2
    assert summary["n_consensus"] == 1
    assert summary["consensus_symbols"] == ["BTC"]
