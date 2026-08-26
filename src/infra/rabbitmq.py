import aio_pika
from aio_pika.abc import AbstractRobustConnection
from aio_pika.pool import Pool


class RabbitMqService:
    def __init__(
        self, url: str, connection_pool_size: int = 10, channel_pool_size: int = 10
    ):
        self.url = url
        self.connection_pool_size = connection_pool_size
        self.channel_pool_size = channel_pool_size
        self.connection_pool = Pool(self.get_connection, max_size=connection_pool_size)
        self.channel_pool: Pool[aio_pika.abc.AbstractRobustChannel] | None = None

    async def get_connection(self):
        return await aio_pika.connect_robust(self.url)

    async def get_channel(self) -> aio_pika.abc.AbstractRobustChannel:
        async with self.connection_pool.acquire() as connection:
            return await connection.channel()

    async def publish(self, exchange: str, routing_key: str, body: str):
        async with self.channel_pool.acquire() as channel:
            await channel.default_exchange.publish(
                aio_pika.Message(body=body.encode()),
                routing_key=routing_key,
                exchange=exchange,
            )
