import asyncio
import json

from aiokafka import AIOKafkaConsumer

from app.config import settings


async def consume_emails() -> None:
    consumer = AIOKafkaConsumer(
        settings.kafka_requests_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_consumer_group,
        auto_offset_reset="earliest",
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
    )

    await consumer.start()

    try:
        async for message in consumer:
            email = message.value
            print("Received customer email:")
            print(email)

            # Next step:
            # Send email to your AI processing service
    finally:
        await consumer.stop()


if __name__ == "__main__":
    asyncio.run(consume_emails())