"""Hermetic, exact-value tests for the pure slippage model math.

Targets ``coinbase/src/slippage_model.py``, which was not part of the earlier
quality_c / hermes_mtf / hermes_portfolio / ensemble / risk-math / risk-parity
bursts. The model's only impure dependency is the time-based ``OrderBookCache``;
these tests inject a tiny deterministic stub cache that returns a hand-built
``OrderBookSnapshot`` (or ``None``), so no clock, socket, credentials, live data
file or operator state is read. Every assertion checks an exact numeric result
of the impact / maker-probability / queue formulas, not just a broad inequality.

Every test is marked ``network_block`` so a forgotten I/O dependency fails fast.
"""

from __future__ import annotations

import pytest

from coinbase.src.slippage_model import (
    OrderBookLevel,
    OrderBookSnapshot,
    OrderType,
    Side,
    SlippageModel,
)


pytestmark = pytest.mark.network_block


class _StubCache:
    """Deterministic drop-in for OrderBookCache: returns a fixed book, no TTL."""

    def __init__(self, book):
        self.book = book

    def get(self, product_id):  # noqa: D401 - matches OrderBookCache.get signature
        return self.book


def _book(bid: float, ask: float, size: float = 10.0) -> OrderBookSnapshot:
    """Explicit-timestamp snapshot; properties are pure functions of the levels."""
    return OrderBookSnapshot(
        product_id="TEST-USD",
        timestamp=0.0,
        bids=[OrderBookLevel(price=bid, size=size)],
        asks=[OrderBookLevel(price=ask, size=size)],
    )


def _model(book) -> SlippageModel:
    return SlippageModel(_StubCache(book))


# --------------------------------------------------------------------------- #
# Market-order impact: exact component math
# --------------------------------------------------------------------------- #

def test_market_buy_slippage_exact_components():
    """base impact + half-spread cost, clamped, then applied to the mid."""
    model = _model(_book(99.0, 101.0))  # mid 100, spread 200bps
    est = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 1.0, 100.0, 1_000
    )
    # 0.0001 * (1/1000) * 10000 = 0.001bps base, plus 200 * 0.3 = 60bps spread.
    assert est.slippage_bps == pytest.approx(60.001)
    assert est.expected_fill_price == pytest.approx(100.60001)
    assert est.fill_probability == est.partial_fill_pct == 1.0
    assert est.maker_probability == 0.0
    assert est.queue_position_estimate == 0
    assert est.estimated_latency_ms == pytest.approx(170.002)


def test_market_sell_is_exact_mirror_of_buy():
    model = _model(_book(99.0, 101.0))
    buy = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 1.0, 100.0, 1_000
    )
    sell = model.estimate_slippage(
        "TEST-USD", Side.SELL, OrderType.MARKET, 1.0, 100.0, 1_000
    )
    assert sell.slippage_bps == buy.slippage_bps
    assert sell.expected_fill_price == pytest.approx(99.39999)
    assert 100.0 - sell.expected_fill_price == pytest.approx(
        buy.expected_fill_price - 100.0
    )


def test_volatility_adjustment_multiplies_base_impact_before_spread():
    """ATR only scales the volume-impact term, never the spread term."""
    model = _model(_book(99.0, 101.0))
    base = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 1.0, 100.0, 1_000, atr=0.0
    )
    volatile = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 1.0, 100.0, 1_000, atr=2.0
    )
    # atr/mid = 0.02 -> multiplier 1 + 0.5*0.02*100 = 2; 0.001 -> 0.002bps.
    assert base.slippage_bps == pytest.approx(60.001)
    assert volatile.slippage_bps == pytest.approx(60.002)
    assert volatile.slippage_bps - base.slippage_bps == pytest.approx(0.001)


def test_urgency_scales_total_impact():
    model = _model(_book(99.0, 101.0))
    passive = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 1.0, 100.0, 1_000, urgency=0.0
    )
    assert passive.slippage_bps == pytest.approx(30.0005)


def test_volume_ratio_is_capped_at_one():
    model = _model(_book(99.0, 101.0))
    huge = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 1_000.0, 100.0, 1.0
    )
    # size/volume = 1000 but the ratio is capped at 1 -> 1bps + 60bps spread.
    assert huge.slippage_bps == pytest.approx(61.0)


def test_impact_is_clamped_to_configured_min_and_max():
    model = _model(_book(99.0, 101.0))
    limit = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.LIMIT, 1.0, 100.0, 1_000
    )
    # No spread cost for a limit order; 0.001bps is pinned up to the floor.
    assert limit.slippage_bps == model.min_slippage_bps == 0.5

    wide = _model(_book(1.0, 1_000.0))
    market = wide.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 1.0, 100.0, 1_000
    )
    # Spread ~19960bps * 0.3 is pinned down to the ceiling.
    assert market.slippage_bps == model.max_slippage_bps == 200.0


def test_latency_is_derived_from_impact():
    model = _model(_book(99.0, 101.0))
    est = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 1.0, 100.0, 1_000
    )
    assert est.estimated_latency_ms == pytest.approx(50 + est.slippage_bps * 2)


# --------------------------------------------------------------------------- #
# Fill probability / partial fills
# --------------------------------------------------------------------------- #

def test_partial_fill_is_volume_over_ten_times_size():
    model = _model(_book(99.0, 101.0))
    full = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 1.0, 100.0, 1_000
    )
    tenth = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 100.0, 100.0, 100.0
    )
    no_volume = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 1.0, 100.0, 0.0
    )
    assert full.partial_fill_pct == full.fill_probability == 1.0
    assert tenth.partial_fill_pct == pytest.approx(0.1)
    assert no_volume.partial_fill_pct == no_volume.fill_probability == 0.5


# --------------------------------------------------------------------------- #
# Maker probability and queue position (deterministic book)
# --------------------------------------------------------------------------- #

def test_limit_order_at_or_through_quote_doubles_maker_probability():
    model = _model(_book(99.0, 101.0))
    buy = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.LIMIT, 1.0, 99.0, 1_000
    )
    sell = model.estimate_slippage(
        "TEST-USD", Side.SELL, OrderType.LIMIT, 1.0, 101.0, 1_000
    )
    assert buy.maker_probability == model.base_maker_prob * 2 == 0.6
    assert sell.maker_probability == 0.6


def test_limit_order_distance_tiers_are_exact():
    """With a tight book the <=5bps and <=20bps branches are reachable."""
    model = _model(_book(99.96, 100.04))
    near_buy = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.LIMIT, 1.0, 99.95, 1_000
    )
    far_buy = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.LIMIT, 1.0, 99.85, 1_000
    )
    near_sell = model.estimate_slippage(
        "TEST-USD", Side.SELL, OrderType.LIMIT, 1.0, 100.05, 1_000
    )
    far_sell = model.estimate_slippage(
        "TEST-USD", Side.SELL, OrderType.LIMIT, 1.0, 100.1, 1_000
    )
    assert near_buy.maker_probability == model.base_maker_prob == 0.3
    assert far_buy.maker_probability == model.base_maker_prob * 0.5 == 0.15
    assert near_sell.maker_probability == 0.3
    assert far_sell.maker_probability == 0.15


def test_maker_probability_falls_to_tenth_beyond_twenty_bps():
    model = _model(_book(99.0, 101.0))
    buy = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.LIMIT, 1.0, 98.0, 1_000
    )
    sell = model.estimate_slippage(
        "TEST-USD", Side.SELL, OrderType.LIMIT, 1.0, 102.0, 1_000
    )
    assert buy.maker_probability == model.base_maker_prob * 0.1 == 0.03
    assert sell.maker_probability == 0.03


def test_queue_position_is_depth_over_order_size():
    model = _model(_book(99.0, 101.0, size=10.0))
    one = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.LIMIT, 1.0, 98.0, 1_000
    )
    two = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.LIMIT, 2.0, 98.0, 1_000
    )
    oversized = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.LIMIT, 20.0, 98.0, 1_000
    )
    assert one.queue_position_estimate == 10
    assert two.queue_position_estimate == 5
    assert oversized.queue_position_estimate == 0


# --------------------------------------------------------------------------- #
# No-book fallbacks and wrapper
# --------------------------------------------------------------------------- #

def test_no_book_uses_reference_price_and_default_spread():
    model = _model(None)
    est = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 1.0, 100.0, 1_000
    )
    # 10bps default spread * 0.3 = 3bps + 0.001bps volume impact.
    assert est.slippage_bps == pytest.approx(3.001)
    assert est.expected_fill_price == pytest.approx(100.03001)
    assert est.estimated_latency_ms == pytest.approx(56.002)


def test_no_book_limit_uses_base_probability_and_zero_queue():
    model = _model(None)
    est = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.LIMIT, 1.0, 100.0, 1_000
    )
    assert est.maker_probability == model.base_maker_prob
    assert est.queue_position_estimate == 0


def test_atr_is_ignored_when_reference_price_is_zero():
    model = _model(None)
    est = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 1.0, 0.0, 1_000, atr=5.0
    )
    assert est.slippage_bps == pytest.approx(3.001)
    assert est.expected_fill_price == 0.0


def test_market_order_cost_matches_slippage_estimate():
    model = _model(_book(99.0, 101.0))
    price, slip, maker = model.estimate_market_order_cost(
        "TEST-USD", Side.BUY, 1.0, 100.0, 1_000, atr=1.0
    )
    est = model.estimate_slippage(
        "TEST-USD", Side.BUY, OrderType.MARKET, 1.0, 100.0, 1_000, atr=1.0
    )
    assert price == est.expected_fill_price
    assert slip == est.slippage_bps
    assert maker == est.maker_probability == 0.0
