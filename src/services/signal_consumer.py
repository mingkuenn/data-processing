from __future__ import annotations

from src.services.models.order import Order
from src.services.models.signal import Signal
from src.utils.sliding_window_average import SlidingWindowAverage
from src.infra.rabbitmq import RabbitMqService

from enum import Enum


class OrderConsumer:
    def __init__(self, mq_service: RabbitMqService):
        self.mq_service = mq_service
        self.sliding_windows: dict[str, SignalAggregate] = {}

    async def consume_order(self, order: Order):
        symbol = order.symbol
        if symbol not in self.sliding_windows:
            self.sliding_windows[symbol] = SignalAggregate()

        # Generate signal
        signal = self.sliding_windows[symbol].order_to_signal(order)
        timestamp = order.window_end

        # Send MQ
        signal_model = Signal(
            symbol=symbol,
            signal_type=signal[0],
            timestamp=timestamp,
            method="SMA Crossover",
            strength=signal[1],
        )
        await self.mq_service.publish(
            exchange="", routing_key="signal_queue", body=signal_model.model_dump_json()
        )


class SignalAggregate:
    def __init__(self):
        self.sma20 = SlidingWindowAverage(window_size=20)
        self.sma50 = SlidingWindowAverage(window_size=50)
        self.previous_difference = None

    def order_to_signal(self, order: Order) -> tuple[SmaSignalType, float]:
        self.sma20.add_value(order.close)
        self.sma50.add_value(order.close)

        difference = self.sma20.get_average() - self.sma50.get_average()
        if self.previous_difference is not None:
            strength = difference / self.sma50.get_average() * 100
            if difference > 0 and self.previous_difference <= 0:
                return SmaSignalType.BUY, strength
            elif difference < 0 and self.previous_difference >= 0:
                return SmaSignalType.SELL, strength
        else:
            return SmaSignalType.HOLD, 0.0


class SmaSignalType(str, Enum):
    BUY = "buy"
    SELL = "sell"
    HOLD = "hold"
