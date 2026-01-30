import asyncio
from typing import Callable, List, Dict, Any, Optional
from datetime import datetime


class TradeEvent:
    """Represents a single trade event"""

    def __init__(self, symbol: str, price: float, quantity: float, timestamp: datetime):
        self.symbol = symbol
        self.price = price
        self.quantity = quantity
        self.timestamp = timestamp

    def to_dict(self) -> Dict[str, Any]:
        return {
            "symbol": self.symbol,
            "price": self.price,
            "quantity": self.quantity,
            "timestamp": self.timestamp,
        }


class TradeStream:
    """Event stream for publishing and subscribing to trade events"""

    def __init__(self, loop: Optional[asyncio.AbstractEventLoop] = None):
        self.subscribers: List[Callable] = []
        self.loop = loop

    def set_event_loop(self, loop: asyncio.AbstractEventLoop):
        """Set the event loop for scheduling async callbacks"""
        self.loop = loop

    def subscribe(self, callback: Callable):
        """Subscribe a callback to receive trade events"""
        self.subscribers.append(callback)

    def publish(self, trade_event: TradeEvent):
        """Publish a trade event to all subscribers"""
        if not self.loop:
            raise RuntimeError("Event loop not set. Call set_event_loop() first.")

        for callback in self.subscribers:
            # Schedule coroutine in the event loop from any thread
            asyncio.run_coroutine_threadsafe(callback(trade_event), self.loop)
