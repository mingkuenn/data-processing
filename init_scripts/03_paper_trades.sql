CREATE TABLE IF NOT EXISTS paper_trades (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(10) NOT NULL,
    side VARCHAR(4) NOT NULL CHECK (side IN ('BUY', 'SELL')),
    price NUMERIC(20, 8) NOT NULL,
    quantity NUMERIC(20, 8) NOT NULL,
    vwap NUMERIC(20, 8) NOT NULL,
    std_dev NUMERIC(20, 8) NOT NULL,
    deviation_sd NUMERIC(10, 4) NOT NULL,
    position_before NUMERIC(20, 8),
    position_after NUMERIC(20, 8),
    trade_time TIMESTAMP WITH TIME ZONE NOT NULL,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Index for querying trades by time
CREATE INDEX idx_paper_trade_time ON paper_trades(trade_time);

-- Index for querying trades by symbol
CREATE INDEX idx_paper_trade_symbol ON paper_trades(symbol);

-- Index for querying trades by side
CREATE INDEX idx_paper_trade_side ON paper_trades(side);
