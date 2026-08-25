from __future__ import annotations

import json
import threading
from collections.abc import Callable

from confluent_kafka import Consumer, Producer

from src.domain.models import MarketTrade


class TradePublisher:
    def __init__(self, bootstrap_servers: str, topic: str):
        self.topic = topic
        self.producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "acks": "all",
                "enable.idempotence": True,
                "compression.type": "zstd",
                "client.id": "market-producer",
            }
        )

    def publish(self, trade: MarketTrade) -> None:
        self.producer.produce(
            self.topic,
            key=trade.symbol,
            value=json.dumps(trade.to_dict()).encode("utf-8"),
        )
        self.producer.poll(0)

    def close(self) -> None:
        self.producer.flush(10)


class TradeConsumer:
    def __init__(self, bootstrap_servers: str, topic: str, group_id: str):
        self.consumer = Consumer(
            {
                "bootstrap.servers": bootstrap_servers,
                "group.id": group_id,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "isolation.level": "read_committed",
                "client.id": "market-writer",
            }
        )
        self.consumer.subscribe([topic])

    def run(
        self,
        handle_batch: Callable[[list[MarketTrade]], None],
        stop_event: threading.Event,
        batch_size: int,
    ) -> None:
        batch: list[MarketTrade] = []
        while not stop_event.is_set():
            message = self.consumer.poll(1.0)
            if message is None:
                if batch:
                    self._commit_batch(batch, handle_batch)
                    batch = []
                continue
            if message.error():
                raise RuntimeError(str(message.error()))
            batch.append(MarketTrade.from_dict(json.loads(message.value())))
            if len(batch) >= batch_size:
                self._commit_batch(batch, handle_batch)
                batch = []

        if batch:
            self._commit_batch(batch, handle_batch)

    def _commit_batch(
        self,
        batch: list[MarketTrade],
        handle_batch: Callable[[list[MarketTrade]], None],
    ) -> None:
        handle_batch(batch)
        self.consumer.commit(asynchronous=False)

    def close(self) -> None:
        self.consumer.close()
