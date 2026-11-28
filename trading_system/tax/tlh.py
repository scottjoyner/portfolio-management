"""Tax-loss harvesting helpers with wash-sale guard.

A loss sale is only harvested if no substantially identical security is
bought within the wash-sale window (default 30 days) before or after the
sale.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from typing import List, Dict, Any, Optional


@dataclass
class WashSaleCheck:
    allowed: bool
    reason: str
    conflicting_trade: Optional[Dict[str, Any]] = None


def is_wash_sale(
    sale_symbol: str,
    sale_date: date,
    recent_trades: List[Dict[str, Any]],
    window_days: int = 30,
    substantially_identical: Optional[Dict[str, List[str]]] = None,
) -> WashSaleCheck:
    """Check whether harvesting a loss on sale_symbol would be a wash sale.

    recent_trades: list of dicts with keys 'symbol', 'side' (BUY/SELL), 'date'
    (date or ISO string). substantially_identical maps a symbol to list of
    symbols considered substantially identical (e.g. ETF pairs).
    """
    identical = {sale_symbol}
    if substantially_identical and sale_symbol in substantially_identical:
        identical.update(substantially_identical[sale_symbol])

    start = sale_date - timedelta(days=window_days)
    end = sale_date + timedelta(days=window_days)

    for t in recent_trades:
        sym = t.get("symbol")
        if sym not in identical:
            continue
        side = str(t.get("side", "")).upper()
        if side != "BUY":
            continue
        tdate = t.get("date")
        if isinstance(tdate, str):
            try:
                tdate = date.fromisoformat(tdate[:10])
            except ValueError:
                continue
        if tdate is None:
            continue
        if start <= tdate <= end and tdate != sale_date:
            return WashSaleCheck(False, f"Wash sale: bought {sym} on {tdate}", t)
    return WashSaleCheck(True, "No wash sale conflict")


def harvestable_loss(
    cost_basis: float,
    market_value: float,
    min_loss: float = 0.0,
) -> float:
    """Return harvestable loss amount (positive) if market_value < cost_basis."""
    loss = cost_basis - market_value
    if loss <= min_loss:
        return 0.0
    return loss
