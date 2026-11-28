"""Wash-sale aware filtering of candidate tax-loss harvests."""

from __future__ import annotations

from datetime import date
from typing import Any, Dict, List

from trading_system.tax.tlh import is_wash_sale, harvestable_loss


def filter_harvest_candidates(
    candidates: List[Dict[str, Any]],
    recent_trades: List[Dict[str, Any]],
    window_days: int = 30,
    substantially_identical: Any = None,
) -> List[Dict[str, Any]]:
    """Filter and annotate candidate loss sales.

    Each candidate: {symbol, cost_basis, market_value, sale_date (date/str)}.
    Returns list with added 'harvestable' and 'wash_sale' fields.
    """
    out = []
    for c in candidates:
        symbol = c["symbol"]
        sale_date = c["sale_date"]
        if isinstance(sale_date, str):
            sale_date = date.fromisoformat(sale_date[:10])
        loss = harvestable_loss(c.get("cost_basis", 0.0), c.get("market_value", 0.0))
        ws = is_wash_sale(symbol, sale_date, recent_trades, window_days, substantially_identical)
        entry = dict(c)
        entry["harvestable_loss"] = loss
        entry["wash_sale"] = not ws.allowed
        entry["wash_sale_reason"] = ws.reason
        entry["eligible"] = (loss > 0) and ws.allowed
        out.append(entry)
    return out
