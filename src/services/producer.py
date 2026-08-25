from __future__ import annotations

import threading

from src.messaging.kafka import TradePublisher
from src.providers.alpaca import AlpacaTradeStream
from src.utils.metrics import Metrics


class MarketProducerService:
    def __init__(
        self,
        provider: AlpacaTradeStream,
        publisher: TradePublisher,
        metrics: Metrics,
    ):
        self.provider = provider
        self.publisher = publisher
        self.metrics = metrics

    def run(self, stop_event: threading.Event) -> None:
        self.provider.run(self.publish)

    def publish(self, trade) -> None:
        self.publisher.publish(trade)
        self.metrics.inc("market_messages_published_total", symbol=trade.symbol)
        self.metrics.set(
            "market_last_event_timestamp_seconds",
            trade.event_time.timestamp(),
            symbol=trade.symbol,
        )

    def close(self) -> None:
        self.provider.close()
        self.publisher.close()
