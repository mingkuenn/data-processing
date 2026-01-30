import asyncio
from collections import deque
from datetime import datetime, timedelta
from typing import Deque, Dict
import math
from src.utils.db import Database
from src.raw_trades.trade_stream import TradeEvent


class PaperTrader:
    """Paper trading strategy using VWAP ± 2 standard deviations"""

    def __init__(
        self,
        db: Database,
        window_size: int = 100,
        time_window_seconds: int = 300,
        position_size: float = 0.01,
    ):
        """Initialize paper trader.

        Args:
            db: Database instance for storing trades
            window_size: Number of trades to keep in sliding window for VWAP calculation
            time_window_seconds: Time window in seconds for VWAP calculation
            position_size: Size of each trade in BTC
        """
        self.db = db
        self.window_size = window_size
        self.time_window = timedelta(seconds=time_window_seconds)
        self.position_size = position_size

        # Sliding window of recent trades per symbol
        self.windows: Dict[str, Deque[TradeEvent]] = {}

        # Current positions per symbol (positive = long, negative = short)
        self.positions: Dict[str, float] = {}

    async def on_trade(self, trade_event: TradeEvent):
        """Handle incoming trade event and check for trading signals"""
        symbol = trade_event.symbol

        # Initialize window and position for this symbol if needed
        if symbol not in self.windows:
            self.windows[symbol] = deque(maxlen=self.window_size)
            self.positions[symbol] = 0.0

        # Add trade to sliding window
        self.windows[symbol].append(trade_event)

        # Remove old trades outside time window
        self._clean_old_trades(symbol, trade_event.timestamp)

        # Check for trading signals
        await self._check_signal(symbol, trade_event)

    def _clean_old_trades(self, symbol: str, current_time: datetime):
        """Remove trades older than time window"""
        window = self.windows[symbol]
        cutoff_time = current_time - self.time_window

        while window and window[0].timestamp < cutoff_time:
            window.popleft()

    def _calculate_vwap_and_std(self, symbol: str):
        """Calculate VWAP and standard deviation from sliding window"""
        window = self.windows[symbol]

        if len(window) < 10:
            return None, None

        # Calculate VWAP: sum(price * volume) / sum(volume)
        total_pv = sum(trade.price * trade.quantity for trade in window)
        total_volume = sum(trade.quantity for trade in window)

        if total_volume == 0:
            return None, None

        vwap = total_pv / total_volume

        # Calculate standard deviation of prices
        prices = [trade.price for trade in window]
        mean_price = sum(prices) / len(prices)
        variance = sum((p - mean_price) ** 2 for p in prices) / len(prices)
        std_dev = math.sqrt(variance)

        return vwap, std_dev

    async def _check_signal(self, symbol: str, trade_event: TradeEvent):
        """Check if current price triggers a buy/sell signal"""
        vwap, std_dev = self._calculate_vwap_and_std(symbol)

        if vwap is None or std_dev is None or std_dev == 0:
            return

        current_price = trade_event.price
        upper_band = vwap + (2 * std_dev)
        lower_band = vwap - (2 * std_dev)

        # Calculate how many standard deviations away from VWAP
        deviation_sd = (current_price - vwap) / std_dev

        current_position = self.positions[symbol]

        # Buy signal: price at lower band (VWAP - 2SD) and not already long
        if current_price <= lower_band and current_position <= 0:
            await self._execute_trade(
                symbol=symbol,
                side="BUY",
                price=current_price,
                quantity=self.position_size,
                vwap=vwap,
                std_dev=std_dev,
                deviation_sd=deviation_sd,
                timestamp=trade_event.timestamp,
            )

        # Sell signal: price at upper band (VWAP + 2SD) and not already short
        elif current_price >= upper_band and current_position >= 0:
            await self._execute_trade(
                symbol=symbol,
                side="SELL",
                price=current_price,
                quantity=self.position_size,
                vwap=vwap,
                std_dev=std_dev,
                deviation_sd=deviation_sd,
                timestamp=trade_event.timestamp,
            )

    async def _execute_trade(
        self,
        symbol: str,
        side: str,
        price: float,
        quantity: float,
        vwap: float,
        std_dev: float,
        deviation_sd: float,
        timestamp: datetime,
    ):
        """Execute a paper trade and store in database"""
        position_before = self.positions[symbol]

        # Update position
        if side == "BUY":
            self.positions[symbol] += quantity
        else:  # SELL
            self.positions[symbol] -= quantity

        position_after = self.positions[symbol]

        # Store trade in database
        conn = await self.db.get_connection()
        try:
            cursor = conn.cursor()
            await cursor.execute(
                """
                INSERT INTO paper_trades 
                (symbol, side, price, quantity, vwap, std_dev, deviation_sd, 
                 position_before, position_after, trade_time)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    symbol,
                    side,
                    price,
                    quantity,
                    vwap,
                    std_dev,
                    deviation_sd,
                    position_before,
                    position_after,
                    timestamp,
                ),
            )
            await conn.commit()
            await cursor.close()
        except Exception as e:
            await conn.rollback()
            raise
        finally:
            await self.db.release_connection(conn)

    def get_position(self, symbol: str) -> float:
        """Get current position for a symbol"""
        return self.positions.get(symbol, 0.0)

    async def close(self):
        """Cleanup trader resources"""
        pass
