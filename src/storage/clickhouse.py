from __future__ import annotations

from clickhouse_connect import get_client

from src.domain.models import MarketTrade


class ClickHouseTradeStore:
    def __init__(self, host: str, port: int, database: str, user: str, password: str):
        self.client = get_client(
            host=host,
            port=port,
            username=user,
            password=password,
            database=database,
        )

    def write_batch(self, trades: list[MarketTrade]) -> None:
        self.client.insert(
            "trades",
            [
                [
                    trade.event_id,
                    trade.symbol,
                    trade.price,
                    trade.quantity,
                    trade.trade_id,
                    trade.source,
                    trade.event_time,
                ]
                for trade in trades
            ],
            column_names=[
                "event_id",
                "symbol",
                "price",
                "quantity",
                "trade_id",
                "source",
                "event_time",
            ],
        )

    def close(self) -> None:
        self.client.close()
