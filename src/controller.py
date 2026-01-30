import asyncio
import signal
import threading
from src.utils.db import Database
from src.raw_trades.trade_stream import TradeStream
from src.raw_trades.websocket_client import BinanceWebSocketClient
from src.raw_trades.realtime_pipe import RealtimePipe
from src.signals.signal_analyzer import SlidingWindowAnalyzer
from src.trading.paper_trader import PaperTrader
from src.utils.logger import setup_logger

logger = setup_logger(__name__)


class TradingController:
    """Master controller that owns the event loop and coordinates all components"""

    def __init__(self, db_config: dict, batch_size: int = 100):
        self.db_config = db_config
        self.batch_size = batch_size
        self.loop = None

        # Core components
        self.db = None
        self.trade_stream = TradeStream()
        self.websocket_client = None
        self.realtime_pipe = None
        self.signal_analyzer = None
        self.paper_trader = None

        # Shutdown flag
        self.shutdown_event = asyncio.Event()

    async def initialize(self):
        logger.info("Initializing Trading Controller...")
        self.db = Database(db_config=self.db_config)
        await self.db.connect()
        logger.info("Database connected.")

        # Initialize realtime pipe (DB writer)
        self.realtime_pipe = RealtimePipe(db=self.db, batch_size=self.batch_size)

        # Initialize signal analyzer
        self.signal_analyzer = SlidingWindowAnalyzer(
            db=self.db, window_size=100, time_window_seconds=60
        )
        self.paper_trader = PaperTrader(
            db=self.db, window_size=100, time_window_seconds=300, position_size=0.01
        )

        # Subscribe components to trade stream
        self.trade_stream.subscribe(self.realtime_pipe.on_trade)
        self.trade_stream.subscribe(self.signal_analyzer.on_trade)
        self.trade_stream.subscribe(self.paper_trader.on_trade)
        self.trade_stream.subscribe(self.realtime_pipe.on_trade)
        self.trade_stream.subscribe(self.signal_analyzer.on_trade)

        # Initialize WebSocket client (will publish to stream)
        self.websocket_client = BinanceWebSocketClient(
            trade_stream=self.trade_stream, symbols=["btcusdt@trade"]
        )

    async def run(self):
        """Run the trading system"""
        await self.initialize()

        logger.info("Trading system initialized and starting...")
        # Get the running event loop
        self.loop = asyncio.get_running_loop()

        # Set event loop on trade stream for cross-thread async calls
        self.trade_stream.set_event_loop(self.loop)

        # Setup signal handlers for graceful shutdown
        for sig in (signal.SIGTERM, signal.SIGINT):
            self.loop.add_signal_handler(
                sig, lambda: asyncio.create_task(self.shutdown())
            )

        # Start WebSocket in separate thread (blocking operation)
        ws_thread = threading.Thread(target=self.websocket_client.start, daemon=True)
        ws_thread.start()

        # Wait for shutdown signal
        await self.shutdown_event.wait()

    async def shutdown(self):
        """Gracefully shutdown all components"""
        logger.info("Shutting down trading system...")
        # Close all components
        if self.paper_trader:
            await self.paper_trader.close()

        if self.realtime_pipe:
            await self.realtime_pipe.close()

        if self.signal_analyzer:
            await self.signal_analyzer.close()

        # Close shared database connection
        if self.db:
            await self.db.close_all_connections()

        # Signal shutdown complete
        self.shutdown_event.set()
