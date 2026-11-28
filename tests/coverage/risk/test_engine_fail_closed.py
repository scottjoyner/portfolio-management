"""Safety hardenings for the fail-closed order gate in ``trading_system.risk.engine``.

At HEAD, ``risk.drawdown.service`` and ``risk.kill_switch.service`` already have
100% line/branch coverage from ``tests/coverage/risk``. ``risk.engine`` is the
component that actually admits or rejects order intents and its drawdown-halt,
notional-cap and malformed-input branches were still uncovered. These tests are
pure in-memory unit tests: no exchange, DB, network, wallet or credentials.
"""

import unittest
from types import SimpleNamespace

from trading_system.core.models.domain import (
    CapitalBucketType,
    ExchangeTrustScore,
    OrderIntent,
    RiskMode,
)
from trading_system.risk.engine import RiskEngine, RiskPolicy


def _intent(**overrides):
    """A well-formed, hermetic order intent (no venue or account is contacted)."""
    values = {
        "strategy_id": "s",
        "product_id": "BTC-USD",
        "side": "BUY",
        "order_type": "LIMIT",
        "size": 0.01,
        "price": 30_000.0,
        "rationale": "test",
        "bucket": CapitalBucketType.ACTIVE_TRADING,
        "risk_mode": RiskMode.NORMAL,
        "reduce_only": False,
    }
    values.update(overrides)
    return OrderIntent(**values)


def _raw_intent(**overrides):
    """An intent with values pydantic would reject, to exercise gate validation."""
    values = {
        "strategy_id": "s",
        "product_id": "BTC-USD",
        "side": "BUY",
        "order_type": "LIMIT",
        "size": 0.01,
        "price": 30_000.0,
        "bucket": CapitalBucketType.ACTIVE_TRADING,
        "risk_mode": RiskMode.NORMAL,
        "reduce_only": False,
    }
    values.update(overrides)
    return SimpleNamespace(**values)


class TestDrawdownHaltGate(unittest.TestCase):
    def setUp(self):
        self.engine = RiskEngine(RiskPolicy(drawdown_halt_pct=0.2))

    def test_below_threshold_allows(self):
        self.engine.set_live_drawdown_pct(0.199)
        allowed, reason = self.engine.evaluate(_intent())
        self.assertTrue(allowed)
        self.assertEqual(reason, "approved")

    def test_exactly_at_threshold_blocks(self):
        # The gate uses >=: reaching the cap must halt, not only exceeding it.
        self.engine.set_live_drawdown_pct(0.2)
        allowed, reason = self.engine.evaluate(_intent())
        self.assertFalse(allowed)
        self.assertIn("drawdown halt", reason)

    def test_above_threshold_blocks(self):
        self.engine.set_live_drawdown_pct(0.35)
        allowed, _ = self.engine.evaluate(_intent())
        self.assertFalse(allowed)

    def test_reduce_only_allowed_while_halted(self):
        # Risk-reducing orders are the recovery path out of a halt.
        self.engine.set_live_drawdown_pct(0.5)
        allowed, reason = self.engine.evaluate(_intent(reduce_only=True))
        self.assertTrue(allowed)
        self.assertEqual(reason, "approved")

    def test_negative_drawdown_rejected_and_state_unchanged(self):
        with self.assertRaises(ValueError):
            self.engine.set_live_drawdown_pct(-0.01)
        self.assertEqual(self.engine.live_drawdown_pct, 0.0)
        allowed, _ = self.engine.evaluate(_intent())
        self.assertTrue(allowed)

    def test_threshold_is_policy_configurable(self):
        tight = RiskEngine(RiskPolicy(drawdown_halt_pct=0.05))
        tight.set_live_drawdown_pct(0.06)
        allowed, _ = tight.evaluate(_intent())
        self.assertFalse(allowed)
        # The original engine is independent: no shared/global halt state.
        allowed, _ = self.engine.evaluate(_intent())
        self.assertTrue(allowed)


class TestNotionalCapGate(unittest.TestCase):
    def setUp(self):
        self.engine = RiskEngine(RiskPolicy(max_order_notional=1_000.0))

    def test_notional_exactly_at_cap_allowed(self):
        allowed, reason = self.engine.evaluate(_intent(size=0.02, price=50_000.0))
        self.assertTrue(allowed)
        self.assertEqual(reason, "approved")

    def test_notional_over_cap_blocked(self):
        allowed, reason = self.engine.evaluate(_intent(size=0.03, price=50_000.0))
        self.assertFalse(allowed)
        self.assertIn("notional", reason)

    def test_reduce_only_over_cap_allowed(self):
        allowed, _ = self.engine.evaluate(
            _intent(size=0.03, price=50_000.0, reduce_only=True)
        )
        self.assertTrue(allowed)


class TestMalformedIntentFailsClosed(unittest.TestCase):
    def setUp(self):
        self.engine = RiskEngine(RiskPolicy())

    def test_non_numeric_size_rejected(self):
        allowed, reason = self.engine.evaluate(_raw_intent(size="abc"))
        self.assertFalse(allowed)
        self.assertIn("invalid order size", reason)

    def test_zero_size_rejected(self):
        allowed, reason = self.engine.evaluate(_intent(size=0))
        self.assertFalse(allowed)
        self.assertIn("invalid order size", reason)

    def test_non_numeric_price_rejected(self):
        allowed, reason = self.engine.evaluate(_raw_intent(price="abc"))
        self.assertFalse(allowed)
        self.assertIn("invalid mark price", reason)

    def test_unknown_bucket_rejected(self):
        allowed, reason = self.engine.evaluate(_raw_intent(bucket="NOT_A_BUCKET"))
        self.assertFalse(allowed)
        self.assertIn("unknown capital bucket", reason)

    def test_unknown_risk_mode_rejected(self):
        allowed, reason = self.engine.evaluate(_raw_intent(risk_mode="NOT_A_MODE"))
        self.assertFalse(allowed)
        self.assertIn("unknown risk mode", reason)


class TestOperatorModeControl(unittest.TestCase):
    def test_disabling_mode_blocks_then_enabling_restores(self):
        engine = RiskEngine(RiskPolicy())
        intent = _intent(risk_mode=RiskMode.AGGRESSIVE)
        allowed, _ = engine.evaluate(intent)
        self.assertTrue(allowed)

        engine.disable_mode(RiskMode.AGGRESSIVE)
        allowed, reason = engine.evaluate(intent)
        self.assertFalse(allowed)
        self.assertIn("not operator-enabled", reason)

        # Re-enabling accepts the stable string value across duplicate imports.
        engine.enable_mode("aggressive")
        allowed, _ = engine.evaluate(intent)
        self.assertTrue(allowed)

    def test_untrusted_exchange_allows_reduce_only(self):
        engine = RiskEngine(RiskPolicy())
        engine.set_exchange_trust(ExchangeTrustScore.UNTRUSTED)
        allowed, _ = engine.evaluate(_intent())
        self.assertFalse(allowed)
        allowed, _ = engine.evaluate(_intent(reduce_only=True))
        self.assertTrue(allowed)

    def test_locked_reserve_cannot_fund_risk_increasing_order(self):
        engine = RiskEngine(RiskPolicy())
        intent = _intent(bucket=CapitalBucketType.LOCKED_RESERVE)
        allowed, reason = engine.evaluate(intent)
        self.assertFalse(allowed)
        self.assertIn("locked reserve", reason)
        allowed, _ = engine.evaluate(
            _intent(bucket=CapitalBucketType.LOCKED_RESERVE, reduce_only=True)
        )
        self.assertTrue(allowed)


class TestPolicyValidation(unittest.TestCase):
    def test_zero_drawdown_threshold_rejected(self):
        with self.assertRaises(ValueError):
            RiskPolicy(drawdown_halt_pct=0)

    def test_drawdown_threshold_above_one_rejected(self):
        with self.assertRaises(ValueError):
            RiskPolicy(drawdown_halt_pct=1.5)

    def test_nonpositive_notional_cap_rejected(self):
        with self.assertRaises(ValueError):
            RiskPolicy(max_order_notional=0)

    def test_invalid_confidence_level_rejected(self):
        with self.assertRaises(ValueError):
            RiskPolicy(confidence_levels=(1.0,))

    def test_portfolio_risk_requires_positions(self):
        with self.assertRaises(ValueError):
            RiskEngine(RiskPolicy()).calculate_portfolio_risk({}, 100_000.0)

    def test_portfolio_risk_requires_positive_lookback(self):
        with self.assertRaises(ValueError):
            RiskEngine(RiskPolicy()).calculate_portfolio_risk(
                {"BTC-USD": {}}, 100_000.0, lookback_days=0
            )

    def test_position_limits_require_positive_portfolio_value(self):
        with self.assertRaises(ValueError):
            RiskEngine(RiskPolicy()).check_position_limits({}, 0)

    def test_var_requires_valid_confidence(self):
        returns = [-0.01] * 25
        with self.assertRaises(ValueError):
            RiskEngine(RiskPolicy()).calculate_value_at_risk(returns, 1.0)


if __name__ == "__main__":
    unittest.main()
