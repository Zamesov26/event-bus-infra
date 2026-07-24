from __future__ import annotations

import pika


class EventBusDebugConsumer:
    def __init__(
        self,
        *,
        host: str = "localhost",
        port: int = 5672,
        username: str = "planner_dev",
        password: str = "123456",
        exchange: str = "events",
    ):
        credentials = pika.PlainCredentials(username, password)

        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=host,
                port=port,
                credentials=credentials,
                virtual_host="/dev"
            )
        )

        self.channel = self.connection.channel()

        self.channel.exchange_declare(
            exchange=exchange,
            exchange_type="topic",
            durable=True,
        )

        result = self.channel.queue_declare(
            queue="",
            exclusive=True,
            auto_delete=True,
        )

        self.queue = result.method.queue

        self.channel.queue_bind(
            exchange=exchange,
            queue=self.queue,
            routing_key="#",
        )

    def run(self) -> None:
        print("Waiting for events...")

        self.channel.basic_consume(
            queue=self.queue,
            auto_ack=True,
            on_message_callback=self._on_message,
        )

        self.channel.start_consuming()

    @staticmethod
    def _on_message(
        ch,
        method,
        properties,
        body: bytes,
    ) -> None:
        print("=" * 80)
        print(f"Routing key: {method.routing_key}")
        print(f"Content type: {properties.content_type}")
        print(f"Headers: {properties.headers}")
        print(body.decode("utf-8"))
        print()


if __name__ == "__main__":
    EventBusDebugConsumer().run()