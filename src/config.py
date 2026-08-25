from __future__ import annotations

import os
from dataclasses import dataclass
from urllib.parse import quote_plus

from dotenv import load_dotenv


@dataclass(frozen=True)
class Settings:
    app_role: str
    alpaca_key_id: str
    alpaca_secret_key: str
    alpaca_feed: str
    symbols: tuple[str, ...]
    kafka_bootstrap_servers: str
    kafka_topic: str
    kafka_group_id: str
    postgres_user: str
    postgres_password: str
    postgres_host: str
    postgres_port: int
    postgres_database: str
    clickhouse_host: str
    clickhouse_port: int
    clickhouse_database: str
    clickhouse_user: str
    clickhouse_password: str
    metrics_port: int
    batch_size: int

    @classmethod
    def from_env(cls) -> "Settings":
        load_dotenv()
        app_role = os.getenv("APP_ROLE", "producer")

        def value(name: str, default: str = "", required: bool = False) -> str:
            value = os.getenv(name)
            if required and not value:
                raise ValueError(f"Missing required environment variable: {name}")
            return value or default

        return cls(
            app_role=app_role,
            alpaca_key_id=os.getenv("APCA_API_KEY_ID", ""),
            alpaca_secret_key=os.getenv("APCA_API_SECRET_KEY", ""),
            alpaca_feed=os.getenv("ALPACA_FEED", "iex"),
            symbols=tuple(
                symbol.strip().upper()
                for symbol in os.getenv("MARKET_SYMBOLS", "AAPL,MSFT,NVDA,SPY").split(",")
                if symbol.strip()
            ),
            kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "redpanda:9092"),
            kafka_topic=os.getenv("KAFKA_TOPIC", "market.trades"),
            kafka_group_id=os.getenv("KAFKA_GROUP_ID", "market-writer-v1"),
            postgres_user=value("POSTGRES_USER", required=app_role == "writer"),
            postgres_password=value("POSTGRES_PASSWORD", required=app_role == "writer"),
            postgres_host=os.getenv("POSTGRES_HOST", "postgres"),
            postgres_port=int(os.getenv("POSTGRES_PORT", "5432")),
            postgres_database=value("POSTGRES_DB", required=app_role == "writer"),
            clickhouse_host=os.getenv("CLICKHOUSE_HOST", "clickhouse"),
            clickhouse_port=int(os.getenv("CLICKHOUSE_PORT", "8123")),
            clickhouse_database=os.getenv("CLICKHOUSE_DB", "market"),
            clickhouse_user=os.getenv("CLICKHOUSE_USER", "default"),
            clickhouse_password=os.getenv("CLICKHOUSE_PASSWORD", ""),
            metrics_port=int(os.getenv("METRICS_PORT", "8000")),
            batch_size=int(os.getenv("BATCH_SIZE", "250")),
        )

    @property
    def postgres_dsn(self) -> str:
        user = quote_plus(self.postgres_user)
        password = quote_plus(self.postgres_password)
        return f"postgresql://{user}:{password}@{self.postgres_host}:{self.postgres_port}/{self.postgres_database}"
