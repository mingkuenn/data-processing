# Real-time market data platform

This repository is a small, production-shaped market-data platform. It consumes
real-time stock trades, distributes them through a durable message queue, stores
the same canonical event in both OLTP and OLAP databases, and periodically
calculates simple risk and prediction outputs for multiple symbols.

It is intentionally an analytical prototype, not a trading system or investment
adviser. The prediction code is a transparent baseline that should be replaced by
a validated model before it is used for decisions.

## Architecture

```text
Alpaca stock WebSocket
          |
          v
  market-producer  -- market.trades -->  Redpanda
                                            |
                                            v
                                      market-writer
                                       /          \
                                      v            v
                              PostgreSQL       ClickHouse
                                (OLTP)            (OLAP)
                                                     |
                                                     v
                                             Spark analytics
                                      /          |          \
                                     v           v           v
                              risk_metrics  correlations  predictions

Prometheus scrapes producer/writer metrics; Grafana displays ingestion health.
```

### Services

- `market-producer` — authenticates to Alpaca’s stock market-data WebSocket and
  publishes normalized trade events.
- `redpanda` — Kafka-compatible durable event bus. `market.trades` is the main
  topic; the producer and writer can be scaled independently later.
- `market-writer` — consumes events with manual offset commits and writes each
  batch to both databases.
- `postgres` — OLTP store for the canonical event record and operational queries.
- `clickhouse` — OLAP store for high-volume time-series queries and analytical
  results.
- `analytics` — Spark job that reads recent ClickHouse data and refreshes risk,
  correlation, return, and prediction outputs.
- `prometheus` and `grafana` — service metrics and an ingestion dashboard.

The Python code keeps provider, messaging, and storage interfaces separate. A
future provider or broker can replace the current adapter without changing the
risk code or database schemas.

## ETL pipeline

1. Extract: Alpaca sends live stock trade messages for the configured symbols.
2. Normalize: `MarketTrade` converts provider payloads into a stable event schema
   with an event ID, symbol, price, quantity, source, and UTC timestamp.
3. Transport: `market-producer` publishes JSON events to Redpanda using an
   idempotent Kafka producer.
4. Load: `market-writer` consumes batches and writes to PostgreSQL and ClickHouse.
   Offsets are committed only after both writes succeed. PostgreSQL uses the
   event ID as a conflict key, making retries safe; ClickHouse uses
   `ReplacingMergeTree` for eventual duplicate replacement.
5. Transform: Spark creates one-minute close prices and log returns from the
   ClickHouse trade table.
6. Analyze: Spark calculates pairwise correlations, annualized volatility, a
   simple 95% return quantile risk measure, and a recent-average-return price
   baseline.
7. Serve: results are stored in ClickHouse tables for dashboards or future model
   training.

## Risk and prediction calculations

The initial calculations are deliberately simple and inspectable:

- Minute return: `log(current_close / previous_close)`.
- Annualized volatility: standard deviation of minute returns multiplied by
  `sqrt(252 * 390)`.
- `var_95`: negative fifth percentile of the observed minute-return distribution.
  This is a simple screening statistic, not a complete portfolio VaR model.
- Correlation: Pearson correlation of aligned minute returns for every symbol
  pair.
- Prediction: last price multiplied by the exponential of recent average return
  projected over the configured horizon.

## Configuration

Create `.env` from this shape and provide real Alpaca credentials:

```dotenv
APCA_API_KEY_ID=your-key
APCA_API_SECRET_KEY=your-secret
ALPACA_FEED=iex
MARKET_SYMBOLS=AAPL,MSFT,NVDA,SPY

POSTGRES_USER=market
POSTGRES_PASSWORD=change-me
POSTGRES_DB=market

BATCH_SIZE=250
ANALYTICS_INTERVAL_SECONDS=60
ANALYTICS_LOOKBACK_MINUTES=1440
PREDICTION_HORIZON_MINUTES=30
```

`iex` is a convenient development feed. Change `ALPACA_FEED` to a feed allowed
by the Alpaca account when broader coverage is needed.

## Run locally with Docker

```bash
docker compose up --build
```

Useful endpoints:

- Grafana: <http://localhost:3000>
- Prometheus: <http://localhost:9090>
- Redpanda Console: <http://localhost:8080>
- Producer metrics: <http://localhost:8000/metrics>
- Writer metrics: <http://localhost:8001/metrics>
- PostgreSQL: `localhost:5434`
- ClickHouse HTTP: <http://localhost:8123>

PostgreSQL and ClickHouse initialization runs when their data volumes are first
created. To rebuild the local databases from scratch, stop the stack and remove
the named volumes deliberately.

## Operational notes

- The local Compose setup is for development. Use a multi-node Redpanda
  deployment, managed PostgreSQL/ClickHouse, secret management, TLS, and
  resource limits for production.
- The queue provides replay and back-pressure. The writer is at-least-once;
  idempotency at the storage boundary is therefore required.
- Analytics currently recalculates a bounded lookback window. A production
  deployment should add a watermark/checkpoint and an offline feature store for
  model training.
- Market data access depends on the provider account and feed entitlements.
