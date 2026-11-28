from dataclasses import dataclass
from decimal import Decimal


@dataclass
class StressScenarioInput:
    name: str
    spot_shock_pct: Decimal
    vol_multiplier: Decimal
    gas_multiplier: Decimal
    liquidity_haircut_pct: Decimal


@dataclass
class StressScenarioResult:
    name: str
    pnl_usd: Decimal
    max_drawdown_usd: Decimal
    time_out_of_range_pct: Decimal
    hedge_failures: int
    fragility_score: Decimal = Decimal("0")

