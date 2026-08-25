from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from typing import Any


@dataclass(frozen=True, slots=True)
class MarketTrade:
    event_id: str
    symbol: str
    price: float
    quantity: float
    event_time: datetime
    source: str = "alpaca"
    trade_id: int | None = None

    @classmethod
    def from_alpaca(cls, payload: dict[str, Any]) -> "MarketTrade":
        timestamp = datetime.fromisoformat(payload["t"].replace("Z", "+00:00"))
        if timestamp.tzinfo is None:
            timestamp = timestamp.replace(tzinfo=timezone.utc)
        symbol = payload["S"].upper()
        trade_id = int(payload["i"])
        return cls(
            event_id=f"alpaca:{symbol}:{trade_id}",
            symbol=symbol,
            price=float(payload["p"]),
            quantity=float(payload["s"]),
            event_time=timestamp,
            trade_id=trade_id,
        )

    def to_dict(self) -> dict[str, Any]:
        values = asdict(self)
        values["event_time"] = self.event_time.isoformat()
        return values

    @classmethod
    def from_dict(cls, values: dict[str, Any]) -> "MarketTrade":
        values = values.copy()
        values["event_time"] = datetime.fromisoformat(values["event_time"])
        return cls(
            **values,
        )
