import json
from typing import Any, Optional

from aiokafka import AIOKafkaProducer

from app.config import settings


class KafkaProducerManager:
    """Manages a shared AIOKafkaProducer lifecycle for publishing JSON events."""

    def __init__(
        self,
        bootstrap_servers: Optional[str] = None,
        default_topic: Optional[str] = None,
    ) -> None:
        self.bootstrap_servers = bootstrap_servers or settings.kafka_bootstrap_servers
        self.default_topic = default_topic or settings.kafka_requests_topic
        self._producer: Optional[AIOKafkaProducer] = None

    async def start(self) -> None:
        if self._producer is not None:
            return
        producer = AIOKafkaProducer(
            bootstrap_servers=self.bootstrap_servers,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        )
        await producer.start()
        self._producer = producer

    async def stop(self) -> None:
        if self._producer is None:
            return
        try:
            await self._producer.stop()
        finally:
            self._producer = None

    async def publish(
        self,
        event: dict[str, Any],
        key: Optional[str] = None,
        topic: Optional[str] = None,
    ) -> None:
        if self._producer is None:
            raise RuntimeError("Kafka producer has not been started")
        target_topic = topic or self.default_topic
        encoded_key = key.encode("utf-8") if key else None
        await self._producer.send_and_wait(target_topic, value=event, key=encoded_key)


async def publish_email(email: dict[str, Any]) -> None:
    """Publish a single email event using a short-lived producer (for CLI checks)."""
    manager = KafkaProducerManager()
    await manager.start()
    try:
        await manager.publish(email)
    finally:
        await manager.stop()