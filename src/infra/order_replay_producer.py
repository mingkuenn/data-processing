from infra.rabbitmq import RabbitMqService


class OrderReplayProducer:
    def __init__(self, static_data_path: str, mq_service: RabbitMqService):
        self.static_data_path = static_data_path
        self.mq_service = mq_service

    async def start(self):
        # Connect to RabbitMQ
        self.mq_service.connect()

        # Read static data from the file
        with open(self.static_data_path, "r") as file:
            static_data = file.read()

        # Publish the static data to RabbitMQ
        self.mq_service.channel.basic_publish(
            exchange="", routing_key="order_replay_queue", body=static_data
        )
