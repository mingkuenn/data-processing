from __future__ import annotations

from psycopg_pool import ConnectionPool


class PostgresTradeStore:
    def __init__(self, dsn: str):
        self.pool = ConnectionPool(conninfo=dsn, min_size=1, max_size=10, open=False)

    def connect(self) -> None:
        self.pool.open(waiting=True, timeout=10)

    def close(self) -> None:
        self.pool.close()
