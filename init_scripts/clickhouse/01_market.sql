CREATE DATABASE IF NOT EXISTS market;

CREATE TABLE IF NOT EXISTS market.trades (
    event_id String,
    symbol LowCardinality(String),
    price Float64,
    quantity Float64,
    trade_id Nullable(Int64),
    source LowCardinality(String),
    event_time DateTime64(3, 'UTC'),
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
ORDER BY (symbol, event_time, event_id);

CREATE TABLE IF NOT EXISTS market.asset_returns (
    symbol LowCardinality(String),
    minute DateTime('UTC'),
    close_price Float64,
    return_value Float64,
    run_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(run_at)
ORDER BY (symbol, minute);

CREATE TABLE IF NOT EXISTS market.risk_metrics (
    symbol LowCardinality(String),
    window_minutes UInt32,
    observations UInt64,
    volatility_annualized Float64,
    var_95 Float64,
    average_return Float64,
    run_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(run_at)
ORDER BY (symbol, window_minutes);

CREATE TABLE IF NOT EXISTS market.correlation_matrix (
    left_symbol LowCardinality(String),
    right_symbol LowCardinality(String),
    window_minutes UInt32,
    correlation Float64,
    run_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(run_at)
ORDER BY (left_symbol, right_symbol, window_minutes);

CREATE TABLE IF NOT EXISTS market.predictions (
    symbol LowCardinality(String),
    horizon_minutes UInt32,
    last_price Float64,
    expected_return Float64,
    predicted_price Float64,
    model_name LowCardinality(String),
    run_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(run_at)
ORDER BY (symbol, horizon_minutes);
