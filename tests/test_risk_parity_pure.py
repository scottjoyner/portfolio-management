"""Hermetic unit tests for the pure risk-parity sizing / correlation helpers.

Covers ``coinbase/src/risk_parity.py``: the correlation-matrix builder, the
portfolio-volatility / marginal-risk math, ``optimize`` (risk-parity weights and
volatility targeting), and the two position-sizing entry points ``allocate``
and ``risk_budget_sizing``.

This is a different helper from the earlier quality_c / hermes_mtf /
hermes_portfolio / ensemble / risk-engine bursts. Every test is marked with
``network_block`` so a forgotten I/O dependency fails fast: all inputs are
in-memory floats/dataclasses and no network, credentials, live data file or
operator state is involved.
"""

from __future__ import annotations

import pytest

from coinbase.src.protocols import Direction, Opportunity
from coinbase.src.risk_parity import RiskParityPortfolio


pytestmark = pytest.mark.network_block


def _opportunity(product_id: str, entry_price: float, base_size: float = 1.0) -> Opportunity:
    """Minimal Opportunity with only the fields the sizer reads."""
    return Opportunity(
        product_id=product_id,
        direction=Direction.LONG,
        instrument_type=None,
        entry_price=entry_price,
        stop_price=entry_price * 0.9,
        target_price=entry_price * 1.1,
        risk_reward=2.0,
        confidence=0.5,
        reason="test",
        strategy_name="test",
        base_size=base_size,
    )


# --------------------------------------------------------------------------- #
# _build_correlation -- pure correlation utility
# --------------------------------------------------------------------------- #

def test_build_correlation_empty_is_empty():
    assert RiskParityPortfolio._build_correlation(0, [], None) == []


def test_build_correlation_default_pairs_and_diagonal():
    corr = RiskParityPortfolio._build_correlation(
        3, ["BTC-USD", "ETH-USD", "SOL-USD"], None
    )
    # Diagonal is always exactly 1, and the matrix is symmetric.
    assert corr == [
        [1.0, 0.5, 0.5],
        [0.5, 1.0, 0.3],
        [0.5, 0.3, 1.0],
    ]
    assert all(corr[i][j] == corr[j][i] for i in range(3) for j in range(3))


def test_build_correlation_reverse_key_lookup_and_default_for_missing_pair():
    corr = RiskParityPortfolio._build_correlation(
        3, ["A", "B", "C"], {("B", "A"): -0.4}
    )
    assert corr[0][1] == corr[1][0] == -0.4
    # Pairs absent from the mapping fall back to 0.3, even when one is present.
    assert corr[0][2] == corr[2][0] == 0.3
    assert corr[1][2] == corr[2][1] == 0.3


def test_build_correlation_ignores_explicit_diagonal():
    corr = RiskParityPortfolio._build_correlation(
        2, ["A", "B"], {("A", "A"): 0.1, ("B", "B"): 0.2}
    )
    assert corr[0][0] == corr[1][1] == 1.0


# --------------------------------------------------------------------------- #
# _portfolio_vol -- closed-form variance math
# --------------------------------------------------------------------------- #

def test_portfolio_vol_perfectly_correlated_is_weighted_average():
    vol = RiskParityPortfolio._portfolio_vol(
        [0.5, 0.5], [0.4, 0.5], [[1.0, 1.0], [1.0, 1.0]]
    )
    assert vol == pytest.approx(0.45)


def test_portfolio_vol_anti_correlated_pair_is_residual():
    vol = RiskParityPortfolio._portfolio_vol(
        [0.5, 0.5], [0.4, 0.5], [[1.0, -1.0], [-1.0, 1.0]]
    )
    assert vol == pytest.approx(0.05)


def test_portfolio_vol_clamps_negative_variance_to_zero():
    # Three pairwise -1 correlations are not a valid PSD matrix; the helper
    # must not raise on the resulting negative variance.
    vol = RiskParityPortfolio._portfolio_vol(
        [1 / 3] * 3,
        [1.0, 1.0, 1.0],
        [[1.0, -1.0, -1.0], [-1.0, 1.0, -1.0], [-1.0, -1.0, 1.0]],
    )
    assert vol == 0.0


def test_portfolio_vol_zero_weights():
    assert RiskParityPortfolio._portfolio_vol(
        [0.0, 0.0], [0.4, 0.5], [[1.0, 0.3], [0.3, 1.0]]
    ) == 0.0


# --------------------------------------------------------------------------- #
# _marginal_risk_contribution
# --------------------------------------------------------------------------- #

def test_marginal_risk_contribution_matches_closed_form():
    w = [0.5, 0.5]
    vols = [0.4, 0.5]
    corr = [[1.0, 0.0], [0.0, 1.0]]
    sigma = RiskParityPortfolio._portfolio_vol(w, vols, corr)
    mrc0 = RiskParityPortfolio._marginal_risk_contribution(0, w, vols, corr)
    mrc1 = RiskParityPortfolio._marginal_risk_contribution(1, w, vols, corr)
    # With zero correlation, MRC_i = w_i * vol_i**2 / portfolio_vol.
    assert mrc0 == pytest.approx(w[0] * vols[0] ** 2 / sigma)
    assert mrc1 == pytest.approx(w[1] * vols[1] ** 2 / sigma)
    assert mrc1 > mrc0  # the more volatile asset carries more marginal risk


def test_marginal_risk_contribution_satisfies_euler_identity():
    w = [0.6, 0.4]
    vols = [0.2, 0.4]
    corr = [[1.0, 0.5], [0.5, 1.0]]
    sigma = RiskParityPortfolio._portfolio_vol(w, vols, corr)
    total = sum(
        w[i] * RiskParityPortfolio._marginal_risk_contribution(i, w, vols, corr)
        for i in range(2)
    )
    assert total == pytest.approx(sigma)


def test_marginal_risk_contribution_zero_variance_does_not_divide_by_zero():
    # Denominator is clamped to 1e-9; a zero numerator stays zero.
    mrc = RiskParityPortfolio._marginal_risk_contribution(
        0, [1.0, 0.0], [0.0, 0.0], [[1.0, 0.0], [0.0, 1.0]]
    )
    assert mrc == 0.0


# --------------------------------------------------------------------------- #
# optimize -- risk-parity weights and volatility targeting
# --------------------------------------------------------------------------- #

def test_optimize_empty_returns_default_result():
    result = RiskParityPortfolio(target_vol=0.2).optimize([], {})
    assert result.assets == []
    assert result.target_vol == 0.2
    assert result.portfolio_vol == 0.0
    assert result.iterations == 0
    assert result.converged is False


def test_optimize_single_asset_clamps_vol_and_skips_leverage():
    p = RiskParityPortfolio(target_vol=0.06)
    result = p.optimize(["A"], {"A": 0.001})
    asset = result.assets[0]
    assert asset.product_id == "A"
    assert asset.volatility == 0.01  # volatility floor
    assert asset.weight == 1.0  # no leverage scaling in the single-asset path
    assert asset.risk_contribution == 0.01
    assert asset.marginal_risk == 0.0
    # Missing volatility falls back to 0.2.
    assert p.optimize(["A"], {}).assets[0].volatility == 0.2


def test_optimize_inverse_volatility_weights_equalize_risk_contributions():
    p = RiskParityPortfolio(tol=1e-9)
    result = p.optimize(["A", "B"], {"A": 0.2, "B": 0.4})
    a, b = result.assets
    # For a symmetric two-asset problem with equal correlations, the less
    # volatile asset receives twice the weight so risk contributions match.
    assert a.weight == pytest.approx(2 * b.weight, rel=1e-4)
    assert a.risk_contribution == pytest.approx(0.5, abs=1e-4)
    assert b.risk_contribution == pytest.approx(0.5, abs=1e-4)
    assert result.concentration == pytest.approx(0.5, abs=1e-4)
    assert result.converged is True


def test_optimize_equal_volatilities_give_equal_weights():
    p = RiskParityPortfolio(tol=1e-9)
    result = p.optimize(["ETH-USD", "SOL-USD"], {"ETH-USD": 0.3, "SOL-USD": 0.3})
    a, b = result.assets
    assert a.weight == pytest.approx(b.weight)
    assert [a.risk_contribution, b.risk_contribution] == pytest.approx([0.5, 0.5], abs=1e-4)


def test_optimize_default_correlations_match_explicit_equivalents():
    p = RiskParityPortfolio(tol=1e-9)
    vols = {"BTC-USD": 0.2, "ETH-USD": 0.4}
    default = p.optimize(["BTC-USD", "ETH-USD"], vols)
    explicit = p.optimize(
        ["BTC-USD", "ETH-USD"], vols, {("ETH-USD", "BTC-USD"): 0.5}
    )
    assert [a.weight for a in default.assets] == pytest.approx(
        [a.weight for a in explicit.assets]
    )

    other = {"A": 0.2, "B": 0.4}
    default_other = p.optimize(["A", "B"], other)
    explicit_other = p.optimize(["A", "B"], other, {("A", "B"): 0.3})
    assert [a.weight for a in default_other.assets] == pytest.approx(
        [a.weight for a in explicit_other.assets]
    )


def test_optimize_correlation_changes_risk_parity_weights():
    p = RiskParityPortfolio(tol=1e-9)
    vols = {"A": 0.2, "B": 0.4}
    diversified = p.optimize(["A", "B"], vols, {("A", "B"): -0.5})
    clustered = p.optimize(["A", "B"], vols, {("A", "B"): 0.9})
    # Negative correlation lets the portfolio hit the volatility target without
    # de-leveraging, so the resulting weights are larger.
    assert diversified.assets[0].weight > clustered.assets[0].weight
    assert [a.risk_contribution for a in diversified.assets] == pytest.approx([0.5, 0.5], abs=1e-4)
    assert [a.risk_contribution for a in clustered.assets] == pytest.approx([0.5, 0.5], abs=1e-4)


def test_optimize_single_iteration_reports_not_converged():
    p = RiskParityPortfolio(max_iter=1)
    result = p.optimize(["A", "B"], {"A": 0.2, "B": 0.4})
    assert result.iterations == 1
    assert result.converged is False


def test_optimize_clamps_zero_volatilities():
    result = RiskParityPortfolio(tol=1e-9).optimize(["A", "B"], {"A": 0.0, "B": -1.0})
    assert [a.volatility for a in result.assets] == [0.01, 0.01]


# --------------------------------------------------------------------------- #
# allocate -- notional-to-base-size conversion
# --------------------------------------------------------------------------- #

def test_allocate_converts_notional_to_base_size():
    p = RiskParityPortfolio(tol=1e-9)
    result = p.optimize(["A", "B"], {"A": 0.2, "B": 0.4})
    sizes = p.allocate(1000.0, result, {"A": 100.0, "B": 50.0})
    for asset in result.assets:
        price = {"A": 100.0, "B": 50.0}[asset.product_id]
        assert sizes[asset.product_id] == pytest.approx(1000.0 * asset.weight / price, abs=1e-8)


def test_allocate_skips_nonpositive_prices_and_defaults_missing_price():
    p = RiskParityPortfolio()
    result = p.optimize(["A"], {"A": 0.3})
    sizes = p.allocate(1000.0, result, {"A": 0.0})
    assert sizes == {}  # zero price is skipped

    # A missing price defaults to 1.0, so size equals the notional.
    assert p.allocate(1000.0, result, {}) == {"A": 1000.0}


def test_allocate_zero_equity():
    p = RiskParityPortfolio()
    result = p.optimize(["A"], {"A": 0.3})
    assert p.allocate(0.0, result, {"A": 100.0}) == {"A": 0.0}


# --------------------------------------------------------------------------- #
# risk_budget_sizing -- Opportunity sizing
# --------------------------------------------------------------------------- #

def test_risk_budget_sizing_empty():
    assert RiskParityPortfolio().risk_budget_sizing([], 1000.0, {}) == []


def test_risk_budget_sizing_sets_size_and_metadata():
    p = RiskParityPortfolio(tol=1e-9)
    opp = _opportunity("A", 100.0, base_size=7.0)
    out = p.risk_budget_sizing([opp], 1000.0, {"A": 0.2})
    assert out == [opp]  # the same Opportunity objects are mutated in place
    # ``allocate`` already converts notional to base units; the sizer divides
    # by the entry price once more, so 1000 * weight(1.0) / 100**2 = 0.1.
    assert opp.base_size == pytest.approx(0.1)
    assert opp.meta["risk_parity_weight"] == 1.0
    assert opp.meta["risk_contribution"] == pytest.approx(0.2)


def test_risk_budget_sizing_zero_size_for_unallocatable_price():
    opp = _opportunity("A", 1e9, base_size=5.0)
    out = RiskParityPortfolio().risk_budget_sizing([opp], 1.0, {"A": 0.2})
    assert out[0].base_size == 0.0


def test_risk_budget_sizing_duplicate_product_ids_are_stable():
    p = RiskParityPortfolio(tol=1e-9)
    first = _opportunity("A", 100.0)
    second = _opportunity("A", 100.0)
    out = p.risk_budget_sizing([first, second], 1000.0, {"A": 0.2})
    assert out == [first, second]
    assert first.base_size == second.base_size == pytest.approx(0.1)
    assert first.meta == second.meta
