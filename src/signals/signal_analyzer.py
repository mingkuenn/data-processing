import asyncio
from collections import deque
from datetime import datetime, timedelta
from typing import Deque, Dict
from src.utils.db import Database
from src.raw_trades.trade_stream import TradeEvent


class SlidingWindowAnalyzer:
    """Analyzes trade stream using sliding window to detect market signals"""

    def __init__(
        self, db: Database, window_size: int = 100, time_window_seconds: int = 60
    ):
        """Initialize signal analyzer.

        Args:
            db: Database instance for storing signals
            window_size: Number of trades to keep in sliding window
            time_window_seconds: Time window in seconds for analysis
        """
        self.db = db
        self.window_size = window_size
        self.time_window = timedelta(seconds=time_window_seconds)

        # Sliding window of recent trades per symbol
        self.windows: Dict[str, Deque[TradeEvent]] = {}

    async def on_trade(self, trade_event: TradeEvent):
        """Handle incoming trade event and analyze for signals"""
        symbol = trade_event.symbol

        # Initialize window for this symbol if needed
        if symbol not in self.windows:
            self.windows[symbol] = deque(maxlen=self.window_size)

        # Add trade to sliding window
        self.windows[symbol].append(trade_event)

        # Remove old trades outside time window
        self._clean_old_trades(symbol, trade_event.timestamp)

        # Analyze window for signals
        await self._analyze_window(symbol)

    def _clean_old_trades(self, symbol: str, current_time: datetime):
        """Remove trades older than time window"""
        window = self.windows[symbol]
        cutoff_time = current_time - self.time_window

        while window and window[0].timestamp < cutoff_time:
            window.popleft()

    async def _analyze_window(self, symbol: str):
        """Analyze sliding window and detect market signals"""
        window = self.windows[symbol]

        if len(window) < 10:  # Need minimum trades for analysis
            return

        # Calculate metrics
        prices = [trade.price for trade in window]
        volumes = [trade.quantity for trade in window]

        avg_price = sum(prices) / len(prices)
        current_price = prices[-1]
        total_volume = sum(volumes)

        # Simple momentum signal: price change vs average
        price_change_pct = ((current_price - avg_price) / avg_price) * 100

        # Detect signals
        signal = None
        if price_change_pct > 0.5 and total_volume > 10:
            signal = "BULLISH"
        elif price_change_pct < -0.5 and total_volume > 10:
            signal = "BEARISH"

        if signal:
            # Store signal in database
            await self._store_signal(
                symbol,
                signal,
                current_price,
                price_change_pct,
                total_volume,
                window[-1].timestamp,
            )

    async def _store_signal(
        self,
        symbol: str,
        signal: str,
        price: float,
        price_change_pct: float,
        volume: float,
        timestamp: datetime,
    ):
        """Store detected signal in database"""
        conn = await self.db.get_connection()
        try:
            cursor = conn.cursor()
            await cursor.execute(
                """
                INSERT INTO market_signals 
                (symbol, signal_type, price, price_change_pct, volume, signal_time)
                VALUES (%s, %s, %s, %s, %s, %s)
                """,
                (symbol, signal, price, price_change_pct, volume, timestamp),
            )
            await conn.commit()
            await cursor.close()
        except Exception as e:
            await conn.rollback()
            raise
        finally:
            await self.db.release_connection(conn)

    async def close(self):
        """Cleanup analyzer resources"""
        pass
