import asyncio
from src.utils.db import Database
from src.raw_trades.trade_stream import TradeEvent


class RealtimePipe:
    """Subscribes to trade stream and batches writes to database"""

    def __init__(self, db: Database, batch_size: int = 100):
        """Initialize realtime pipe with database instance.

        Args:
            db: Database instance for storing trades
            batch_size: Number of trades to batch before flushing to database
        """
        self.db = db
        self.batch_size = batch_size
        self.queue = []
        self._flush_lock = asyncio.Lock()

    async def on_trade(self, trade_event: TradeEvent):
        """Handle incoming trade event from stream"""
        self.queue.append(
            (
                trade_event.symbol,
                trade_event.price,
                trade_event.quantity,
                trade_event.timestamp,
            )
        )

        # Auto-flush when batch size is reached
        if len(self.queue) >= self.batch_size:
            await self.flush()

    async def flush(self):
        """Insert all queued trades to database asynchronously"""
        async with self._flush_lock:
            if not self.queue:
                return

            # Get current batch and clear queue immediately
            batch = self.queue.copy()
            self.queue = []

            conn = await self.db.get_connection()
            try:
                cursor = conn.cursor()
                await cursor.executemany(
                    """
                    INSERT INTO btc_trades (symbol, price, quantity, trade_time)
                    VALUES (%s, %s, %s, %s)
                    """,
                    batch,
                )
                await conn.commit()
                await cursor.close()
            except Exception as e:
                await conn.rollback()
                raise
            finally:
                await self.db.release_connection(conn)

    async def close(self):
        """Flush remaining trades"""
        await self.flush()
