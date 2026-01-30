import websocket
import json
from datetime import datetime
from src.raw_trades.trade_stream import TradeStream, TradeEvent
from src.utils.logger import setup_logger

logger = setup_logger(__name__)


class BinanceWebSocketClient:
    """WebSocket client that publishes trade events to the raw trade stream"""

    def __init__(self, trade_stream: TradeStream, symbols: list = None):
        self.trade_stream = trade_stream
        self.symbols = symbols or ["btcusdt@trade"]
        self.socket_url = "wss://stream.binance.com:9443/ws"
        self.ws = None

    def on_message(self, ws, message):
        data = json.loads(message)
        symbol = data["s"]  # The first response will throw error, ignore it
        price = float(data["p"])
        quantity = float(data["q"])
        timestamp_ms = data["E"]

        # Convert timestamp from milliseconds to datetime
        trade_time = datetime.fromtimestamp(timestamp_ms / 1000)

        # Publish trade event to stream
        trade_event = TradeEvent(symbol, price, quantity, trade_time)
        self.trade_stream.publish(trade_event)
        # logger.info(f"Published trade event: {trade_event}")

    def on_error(self, ws, error):
        logger.error(f"WebSocket error: {error}")

    def on_open(self, ws: websocket.WebSocketApp):
        # Subscribe to trade streams
        subscribe_message = {
            "method": "SUBSCRIBE",
            "params": self.symbols,
            "id": 1,
        }
        ws.send(json.dumps(subscribe_message))
        logger.debug(f"WebSocket opened and subscribed to: {self.symbols}")

    def on_close(self, ws: websocket.WebSocketApp, close_status_code, close_msg):
        logger.info(
            f"WebSocket closed with code: {close_status_code}, message: {close_msg}"
        )

    def start(self):
        """Start the WebSocket connection (blocking)"""
        self.ws = websocket.WebSocketApp(
            self.socket_url,
            on_message=self.on_message,
            on_error=self.on_error,
            on_open=self.on_open,
            on_close=self.on_close,
        )
        self.ws.run_forever()
