from __future__ import annotations

import threading

from src.domain.models import MarketTrade
from src.messaging.kafka import TradeConsumer
from src.storage.clickhouse import ClickHouseTradeStore
from src.storage.postgres import PostgresTradeStore
from src.utils.metrics import Metrics


class MarketWriterService:
    def __init__(
        self,
        consumer: TradeConsumer,
        postgres: PostgresTradeStore,
        clickhouse: ClickHouseTradeStore,
        metrics: Metrics,
        batch_size: int,
    ):
        self.consumer = consumer
        self.postgres = postgres
        self.clickhouse = clickhouse
        self.metrics = metrics
        self.batch_size = batch_size

    def run(self, stop_event: threading.Event) -> None:
        self.postgres.connect()
        self.consumer.run(self.write_batch, stop_event, self.batch_size)

    def write_batch(self, trades: list[MarketTrade]) -> None:
        self.postgres.write_batch(trades)
        self.clickhouse.write_batch(trades)
        for trade in trades:
            self.metrics.inc("market_messages_stored_total", symbol=trade.symbol)
        self.metrics.inc("market_batches_stored_total")

    def close(self) -> None:
        self.consumer.close()
        self.postgres.close()
        self.clickhouse.close()
