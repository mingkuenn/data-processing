from __future__ import annotations

from psycopg_pool import ConnectionPool

from src.domain.models import MarketTrade


class PostgresTradeStore:
    def __init__(self, dsn: str):
        self.pool = ConnectionPool(conninfo=dsn, min_size=1, max_size=10, open=False)

    def connect(self) -> None:
        self.pool.open(waiting=True, timeout=10)

    def write_batch(self, trades: list[MarketTrade]) -> None:
        rows = [
            (
                trade.event_id,
                trade.symbol,
                trade.price,
                trade.quantity,
                trade.trade_id,
                trade.source,
                trade.event_time,
            )
            for trade in trades
        ]
        with self.pool.connection() as connection:
            with connection.cursor() as cursor:
                cursor.executemany(
                    """
                    INSERT INTO market_trades
                        (event_id, symbol, price, quantity, trade_id, source, event_time)
                    VALUES (%s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    rows,
                )

    def close(self) -> None:
        self.pool.close()
