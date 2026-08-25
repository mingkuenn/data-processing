CREATE TABLE IF NOT EXISTS market_trades (
    event_id TEXT PRIMARY KEY,
    symbol VARCHAR(16) NOT NULL,
    price NUMERIC(20, 8) NOT NULL,
    quantity NUMERIC(20, 8) NOT NULL,
    trade_id BIGINT,
    source VARCHAR(32) NOT NULL,
    event_time TIMESTAMP WITH TIME ZONE NOT NULL,
    ingested_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_market_trades_symbol_time
    ON market_trades (symbol, event_time);
