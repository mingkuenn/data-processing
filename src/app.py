from __future__ import annotations

import threading

from src.config import Settings
from src.messaging.kafka import TradeConsumer, TradePublisher
from src.providers.alpaca import AlpacaTradeStream
from src.services.producer import MarketProducerService
from src.services.writer import MarketWriterService
from src.storage.clickhouse import ClickHouseTradeStore
from src.storage.postgres import PostgresTradeStore
from src.utils.metrics import Metrics, MetricsServer


class Application:
    def __init__(self, settings: Settings):
        self.settings = settings
        self.stop_event = threading.Event()
        self.metrics = Metrics()
        self.metrics_server = MetricsServer(self.metrics, port=settings.metrics_port)
        self.service = self._build_service()

    def _build_service(self):
        if self.settings.app_role == "producer":
            if not self.settings.alpaca_key_id or not self.settings.alpaca_secret_key:
                raise ValueError("APCA_API_KEY_ID and APCA_API_SECRET_KEY are required for producer")
            return MarketProducerService(
                AlpacaTradeStream(
                    self.settings.alpaca_key_id,
                    self.settings.alpaca_secret_key,
                    self.settings.alpaca_feed,
                    self.settings.symbols,
                ),
                TradePublisher(
                    self.settings.kafka_bootstrap_servers,
                    self.settings.kafka_topic,
                ),
                self.metrics,
            )
        if self.settings.app_role == "writer":
            return MarketWriterService(
                TradeConsumer(
                    self.settings.kafka_bootstrap_servers,
                    self.settings.kafka_topic,
                    self.settings.kafka_group_id,
                ),
                PostgresTradeStore(self.settings.postgres_dsn),
                ClickHouseTradeStore(
                    self.settings.clickhouse_host,
                    self.settings.clickhouse_port,
                    self.settings.clickhouse_database,
                    self.settings.clickhouse_user,
                    self.settings.clickhouse_password,
                ),
                self.metrics,
                self.settings.batch_size,
            )
        raise ValueError(f"Unsupported APP_ROLE: {self.settings.app_role}")

    def run(self) -> None:
        self.metrics_server.start()
        try:
            self.service.run(self.stop_event)
        finally:
            self.close()

    def stop(self) -> None:
        self.stop_event.set()
        if hasattr(self.service, "provider"):
            self.service.provider.close()

    def close(self) -> None:
        self.service.close()
        self.metrics_server.close()
