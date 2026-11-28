"""Trade journal with attestation for audit/replay."""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass, field, asdict
from typing import Any, Dict, List, Optional


@dataclass
class JournalEntry:
    timestamp: float
    action: str
    symbol: str
    quantity: float
    price: float
    reason: str
    context: Dict[str, Any] = field(default_factory=dict)
    attestation: str = ""

    def compute_attestation(self) -> str:
        payload = json.dumps({
            "timestamp": self.timestamp,
            "action": self.action,
            "symbol": self.symbol,
            "quantity": self.quantity,
            "price": self.price,
            "reason": self.reason,
            "context": self.context,
        }, sort_keys=True)
        return hashlib.sha256(payload.encode()).hexdigest()

    def seal(self) -> None:
        self.attestation = self.compute_attestation()

    def verify(self) -> bool:
        return self.attestation == self.compute_attestation()


class TradeJournal:
    def __init__(self):
        self.entries: List[JournalEntry] = []

    def record(self, action: str, symbol: str, quantity: float, price: float,
               reason: str = "", context: Optional[Dict[str, Any]] = None) -> JournalEntry:
        e = JournalEntry(
            timestamp=time.time(),
            action=action,
            symbol=symbol,
            quantity=quantity,
            price=price,
            reason=reason,
            context=context or {},
        )
        e.seal()
        self.entries.append(e)
        return e

    def verify_all(self) -> bool:
        return all(e.verify() for e in self.entries)

    def by_symbol(self, symbol: str) -> List[JournalEntry]:
        return [e for e in self.entries if e.symbol == symbol]

    def export(self) -> List[Dict[str, Any]]:
        return [asdict(e) for e in self.entries]
