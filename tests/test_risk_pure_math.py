"""Hermetic unit tests for the pure risk-math helpers in ``trading_system/risk``.

Covers concentration checks and historical VaR in ``risk.engine`` plus the
drawdown tracker/monitor in ``risk.drawdown``. This complements -- rather than
repeats -- the earlier quality_c / hermes_mtf / hermes_portfolio / ensemble
bursts. All inputs are in-memory, the clock is pinned with a monkeypatch, and
no network, credentials, live data file or operator state is touched.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

import trading_system.risk.drawdown.service as dd_service
from trading_system.risk.drawdown import DrawdownMonitor, DrawdownTracker
from trading_system.risk.engine import RiskEngine, RiskMetrics, RiskPolicy


class _Intent:
    """Minimal order-intent stand-in: only attributes the gate reads."""

    def __init__(self, size=1.0, price=100.0, **extra):
        self.size = size
        self.price = price
        self.__dict__.update(extra)


class _FixedDateTime:
    """Clock replacement so ``last_updated`` is deterministic."""

    fixed = datetime(2026, 1, 2, 3, 4, 5, tzinfo=timezone.utc)

    @classmethod
    def now(cls, tz=None):
        return cls.fixed


@pytest.fixture
def fixed_clock(monkeypatch):
    monkeypatch.setattr(dd_service, "datetime", _FixedDateTime)
    return _FixedDateTime.fixed


# --------------------------------------------------------------------------- #
# concentration math -- RiskEngine.check_position_limits
# --------------------------------------------------------------------------- #

def test_concentration_boundary_is_exclusive():
    eng = RiskEngine()
    # Exactly 25% is allowed; the limit is a strict ">" comparison.
    assert eng.check_position_limits({"A": {"price": 100, "size": 0.25}}, 100) == []
    assert eng.check_position_limits({"B": {"price": 100, "size": 0.251}}, 100) == [{
        "symbol": "B",
        "violation_type": "concentration_limit_exceeded",
        "message": "B concentration at 25.1% exceeds 25% limit",
        "current_concentration_pct": 25.1,
    }]


def test_concentration_mixed_positions_are_isolated():
    eng = RiskEngine()
    violations = eng.check_position_limits(
        {
            "BAD": "not a dict",
            "BIG": {"price": 300, "size": 1},
            "OK": {"price": 10, "size": 1},
        },
        1000,
    )
    assert [v["symbol"] for v in violations] == ["BAD", "BIG"]
    assert violations[0]["violation_type"] == "invalid_format"
    assert violations[1]["current_concentration_pct"] == 30.0


def test_concentration_missing_none_and_negative_values():
    eng = RiskEngine()
    assert eng.check_position_limits(
        {"EMPTY": {}, "NULL": {"price": None, "size": None}}, 1000
    ) == []
    # A negative (short) value can never breach an upper concentration limit.
    assert eng.check_position_limits({"SHORT": {"price": -300, "size": 1}}, 1000) == []


def test_concentration_coerces_numeric_strings():
    eng = RiskEngine()
    violations = eng.check_position_limits(
        {"A": {"price": "200", "size": "2"}}, 1000
    )
    assert violations[0]["current_concentration_pct"] == 40.0


@pytest.mark.parametrize("portfolio_value", [0, -1])
def test_concentration_rejects_nonpositive_portfolio_value(portfolio_value):
    with pytest.raises(ValueError, match="portfolio_value must be positive"):
        RiskEngine().check_position_limits({"A": {"price": 1, "size": 1}}, portfolio_value)


# --------------------------------------------------------------------------- #
# historical VaR -- RiskEngine.calculate_value_at_risk
# --------------------------------------------------------------------------- #

def _returns():
    # Sorted order: -0.05, -0.04, then eighteen +0.01 readings.
    return [-0.04, -0.05] + [0.01] * 18


def test_var_uses_confidence_index_and_reports_loss_magnitude():
    eng = RiskEngine()
    # int((1 - 0.95) * 20) == 1 -> second-worst return (-0.04).
    assert eng.calculate_value_at_risk(_returns(), 0.95) == pytest.approx(0.04)
    # int((1 - 0.99) * 20) == 0 -> worst return (-0.05).
    assert eng.calculate_value_at_risk(_returns(), 0.99) == pytest.approx(0.05)


def test_var_clamps_index_and_floors_at_zero():
    eng = RiskEngine()
    # int(0.5 * 20) == 10 -> a positive return -> floored to 0.
    assert eng.calculate_value_at_risk(_returns(), 0.5) == 0.0
    assert eng.calculate_value_at_risk([0.01] * 20, 0.95) == 0.0


def test_var_coerces_string_returns():
    eng = RiskEngine()
    values = ["-0.03", "-0.02"] + ["0.02"] * 18
    assert eng.calculate_value_at_risk(values, 0.95) == pytest.approx(0.02)


@pytest.mark.parametrize("returns", [[], [0.01] * 19])
def test_var_requires_twenty_observations(returns):
    with pytest.raises(ValueError, match="Insufficient historical data"):
        RiskEngine().calculate_value_at_risk(returns)


@pytest.mark.parametrize("confidence", [0, -0.1, 1, 1.1])
def test_var_rejects_out_of_range_confidence(confidence):
    with pytest.raises(ValueError, match="confidence_level must be between 0 and 1"):
        RiskEngine().calculate_value_at_risk(_returns(), confidence)


# --------------------------------------------------------------------------- #
# drawdown math -- DrawdownTracker / DrawdownMonitor
# --------------------------------------------------------------------------- #

def test_drawdown_tracks_peak_recovery_and_fixed_timestamp(fixed_clock):
    tracker = DrawdownTracker()
    tracker.update(1000.0)
    assert tracker.peak_value == 1000.0
    assert tracker.drawdown_pct == 0.0
    assert tracker.last_updated == fixed_clock

    tracker.update(800.0)
    assert tracker.drawdown_pct == pytest.approx(0.2)
    assert tracker.halted is True  # threshold boundary is inclusive

    tracker.update(950.0)
    assert tracker.peak_value == 1000.0  # peak is never lost on recovery
    assert tracker.drawdown_pct == pytest.approx(0.05)
    assert tracker.halted is False  # halt clears below the threshold


def test_drawdown_new_peak_clears_drawdown_and_halt(fixed_clock):
    tracker = DrawdownTracker(halt_threshold=0.1)
    tracker.update(500.0)
    tracker.update(400.0)
    assert tracker.halted is True
    tracker.update(700.0)
    assert tracker.peak_value == 700.0
    assert tracker.drawdown_pct == 0.0
    assert tracker.halted is False
    assert tracker.last_updated == fixed_clock


def test_drawdown_nonpositive_peak_never_computes_ratio(fixed_clock):
    tracker = DrawdownTracker()
    tracker.update(-5.0)
    tracker.update(-10.0)
    assert tracker.peak_value == 0.0
    assert tracker.drawdown_pct == 0.0
    assert tracker.halted is False


def test_drawdown_reset_keeps_configured_threshold(fixed_clock):
    tracker = DrawdownTracker(halt_threshold=0.05)
    tracker.update(100.0)
    tracker.update(90.0)
    assert tracker.halted is True
    tracker.reset()
    assert tracker.peak_value == tracker.current_value == tracker.drawdown_pct == 0.0
    assert tracker.halted is False
    assert tracker.last_updated is None
    assert tracker.halt_threshold == 0.05


def test_drawdown_monitor_isolates_portfolios(fixed_clock):
    monitor = DrawdownMonitor()
    monitor.set_halt_threshold("p1", 0.05)
    monitor.update("p1", 100.0)
    monitor.update("p1", 90.0)
    monitor.update("p2", 100.0)
    monitor.update("p2", 99.0)
    assert monitor.is_halted("p1") is True
    assert monitor.is_halted("p2") is False
    assert monitor.get_tracker("p1").halt_threshold == 0.05
    assert monitor.get_tracker("p2").halt_threshold == 0.2

    monitor.reset_portfolio("p1")
    assert "p1" not in monitor.trackers
    assert monitor.is_halted("p2") is False


# --------------------------------------------------------------------------- #
# fail-closed gate -- pure decision logic, no I/O
# --------------------------------------------------------------------------- #

def test_reduce_only_bypasses_every_risk_increasing_block():
    eng = RiskEngine(RiskPolicy(max_order_notional=10.0))
    eng.enable_mode("expert_high_risk")  # mode enablement is not a reduce-only bypass
    eng.set_exchange_trust("UNTRUSTED")
    eng.set_live_drawdown_pct(0.15)
    intent = _Intent(
        size=5.0, price=100.0,
        bucket="locked_reserve", risk_mode="expert_high_risk", reduce_only=True,
    )
    assert eng.evaluate(intent) == (True, "approved")


def test_gate_blocks_each_risk_increasing_condition():
    eng = RiskEngine(RiskPolicy(max_order_notional=10.0))
    assert eng.evaluate(_Intent(bucket="locked_reserve"))[1].startswith("locked reserve")
    eng.set_exchange_trust("UNTRUSTED")
    assert eng.evaluate(_Intent()) == (False, "exchange is untrusted")
    eng.set_exchange_trust("HEALTHY")
    assert eng.evaluate(_Intent(risk_mode="expert_high_risk"))[1].startswith("risk mode")
    eng.enable_mode("expert_high_risk")
    assert eng.evaluate(_Intent(risk_mode="expert_high_risk", price=1.0)) == (True, "approved")
    eng.disable_mode("EXPERT_HIGH_RISK")
    assert eng.evaluate(_Intent(risk_mode="expert_high_risk"))[1].startswith("risk mode")

    eng.set_live_drawdown_pct(0.15)  # equals the halt threshold
    assert eng.evaluate(_Intent()) == (False, "drawdown halt is active")
    eng.set_live_drawdown_pct(0.0)
    assert eng.evaluate(_Intent(size=1.0, price=100.0)) == (
        False, "order notional exceeds risk policy"
    )


def test_gate_notional_cap_is_exclusive_and_coerces_inputs():
    eng = RiskEngine()
    assert eng.evaluate(_Intent(size=1.0, price=100_000.0)) == (True, "approved")
    assert eng.evaluate(_Intent(size=1.0, price=100_000.01))[0] is False
    with pytest.raises(ValueError, match="drawdown_pct cannot be negative"):
        eng.set_live_drawdown_pct(-0.01)


def test_gate_rejects_unusable_intents():
    eng = RiskEngine()
    assert eng.evaluate(None) == (False, "no intent provided")
    assert eng.evaluate(_Intent(size=object())) == (False, "invalid order size")
    assert eng.evaluate(_Intent(size=1.0, price=object())) == (False, "invalid mark price")
    assert eng.evaluate(_Intent(price=0.0)) == (False, "invalid mark price")


# --------------------------------------------------------------------------- #
# policy / serialization helpers
# --------------------------------------------------------------------------- #

@pytest.mark.parametrize("levels", [(), (0.0,), (1.0,), (0.5, -0.1)])
def test_risk_policy_rejects_invalid_confidence_levels(levels):
    with pytest.raises(ValueError, match="confidence levels must be between 0 and 1"):
        RiskPolicy(levels)


@pytest.mark.parametrize(
    "kwargs",
    [{"drawdown_halt_pct": 0.0}, {"drawdown_halt_pct": 1.1}, {"max_order_notional": 0.0}],
)
def test_risk_policy_rejects_invalid_limits(kwargs):
    with pytest.raises(ValueError):
        RiskPolicy(**kwargs)


def test_risk_metrics_to_dict_rounds_and_distinguishes_flat_from_unknown():
    metrics = RiskMetrics(
        var_95=1.2345, var_99=2.3456, expected_shortfall_95=3.4565,
        expected_shortfall_99=4.5675, max_drawdown=-0.25, current_drawdown=0.0,
    )
    result = metrics.to_dict()
    assert result["var_95"] == 1.23
    assert result["max_drawdown_pct"] == -0.25
    assert result["current_drawdown_pct"] == 0.0
    assert result["has_correlation_matrix"] is False
