CREATE TABLE IF NOT EXISTS market_signals (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    signal_type VARCHAR(20) NOT NULL,
    price NUMERIC(20, 8) NOT NULL,
    price_change_pct NUMERIC(10, 4),
    volume NUMERIC(20, 8),
    signal_time TIMESTAMP WITH TIME ZONE NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Index for querying signals by time
CREATE INDEX idx_signal_time ON market_signals(signal_time);

-- Index for querying signals by symbol
CREATE INDEX idx_signal_symbol ON market_signals(symbol);
