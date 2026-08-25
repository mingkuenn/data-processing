from __future__ import annotations

import json
import threading
import time
from collections.abc import Callable

import websocket

from src.domain.models import MarketTrade
from src.utils.logger import setup_logger

logger = setup_logger(__name__)


class AlpacaTradeStream:
    def __init__(self, key_id: str, secret_key: str, feed: str, symbols: tuple[str, ...]):
        self.url = f"wss://stream.data.alpaca.markets/v2/{feed}"
        self.key_id = key_id
        self.secret_key = secret_key
        self.symbols = symbols
        self.socket: websocket.WebSocketApp | None = None
        self.stop_event = threading.Event()

    def run(self, publish: Callable[[MarketTrade], None]) -> None:
        while not self.stop_event.is_set():
            self.socket = websocket.WebSocketApp(
                self.url,
                on_open=self._on_open,
                on_message=lambda ws, message: self._on_message(message, publish),
                on_error=self._on_error,
                on_close=self._on_close,
            )
            self.socket.run_forever(ping_interval=20, ping_timeout=10)
            if not self.stop_event.is_set():
                time.sleep(5)

    def _on_open(self, ws: websocket.WebSocketApp) -> None:
        ws.send(json.dumps({"action": "auth", "key": self.key_id, "secret": self.secret_key}))

    def _on_message(self, message: str, publish: Callable[[MarketTrade], None]) -> None:
        payloads = json.loads(message)
        for payload in payloads if isinstance(payloads, list) else [payloads]:
            if payload.get("T") == "t":
                publish(MarketTrade.from_alpaca(payload))
            elif payload.get("T") == "success" and payload.get("msg") == "authenticated":
                if self.socket:
                    self.socket.send(
                        json.dumps({"action": "subscribe", "trades": list(self.symbols)})
                    )
                logger.info("Subscribed to Alpaca trades: %s", ",".join(self.symbols))
            elif payload.get("T") == "error":
                logger.error("Alpaca stream error: %s", payload)

    @staticmethod
    def _on_error(_ws, error) -> None:
        logger.error("Alpaca WebSocket error: %s", error)

    @staticmethod
    def _on_close(_ws, status_code, message) -> None:
        logger.warning("Alpaca WebSocket closed: %s %s", status_code, message)

    def close(self) -> None:
        self.stop_event.set()
        if self.socket:
            self.socket.close()
