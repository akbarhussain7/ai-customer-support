import asyncio
import json
import unittest
from typing import Optional
from unittest.mock import AsyncMock, patch
import sys

from aiokafka.errors import KafkaError
from fastapi.testclient import TestClient

from app.kafka.producer import KafkaProducerManager, publish_email
from app.main import app

sys.path.append("..")


async def _idle_consumer() -> None:
    try:
        await asyncio.Future()
    except asyncio.CancelledError:
        raise


async def _idle_poller(_producer) -> None:
    try:
        await asyncio.Future()
    except asyncio.CancelledError:
        raise


class FakeAIOKafkaProducer:
    def __init__(self, bootstrap_servers: str, value_serializer) -> None:
        self.bootstrap_servers = bootstrap_servers
        self.value_serializer = value_serializer
        self.started = False
        self.stopped = False
        self.sent: list[tuple[str, bytes, Optional[bytes]]] = []

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    async def send_and_wait(self, topic: str, value: dict, key=None) -> None:
        serialized = self.value_serializer(value)
        self.sent.append((topic, serialized, key))


class SupportApiTests(unittest.TestCase):
    def test_health_and_lifespan_starts_and_stops_producer_and_consumer(self) -> None:
        created_producers: list[FakeAIOKafkaProducer] = []
        consumer_state = {"started": False, "cancelled": False}
        poller_state = {"started": False, "cancelled": False}

        async def tracked_consumer() -> None:
            consumer_state["started"] = True
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                consumer_state["cancelled"] = True
                raise

        async def tracked_poller(_producer) -> None:
            poller_state["started"] = True
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                poller_state["cancelled"] = True
                raise

        def fake_factory(bootstrap_servers: str, value_serializer):
            producer = FakeAIOKafkaProducer(bootstrap_servers, value_serializer)
            created_producers.append(producer)
            return producer

        with (
            patch("app.kafka.producer.AIOKafkaProducer", side_effect=fake_factory),
            patch("app.main.consume_emails", side_effect=tracked_consumer),
            patch("app.main.run_gmail_poller", side_effect=tracked_poller),
        ):
            with TestClient(app) as client:
                response = client.get("/health")
                self.assertEqual(response.status_code, 200)
                self.assertEqual(response.json(), {"status": "ok"})
                self.assertEqual(len(created_producers), 1)
                self.assertTrue(created_producers[0].started)
                self.assertFalse(created_producers[0].stopped)
                self.assertTrue(consumer_state["started"])
                self.assertFalse(consumer_state["cancelled"])
                self.assertTrue(poller_state["started"])
                self.assertFalse(poller_state["cancelled"])

        self.assertTrue(created_producers[0].stopped)
        self.assertTrue(consumer_state["cancelled"])
        self.assertTrue(poller_state["cancelled"])

    def test_post_support_request_publishes_event(self) -> None:
        created_producers: list[FakeAIOKafkaProducer] = []

        def fake_factory(bootstrap_servers: str, value_serializer):
            producer = FakeAIOKafkaProducer(bootstrap_servers, value_serializer)
            created_producers.append(producer)
            return producer

        with (
            patch("app.kafka.producer.AIOKafkaProducer", side_effect=fake_factory),
            patch("app.main.consume_emails", side_effect=_idle_consumer),
            patch("app.main.run_gmail_poller", side_effect=_idle_poller),
        ):
            with TestClient(app) as client:
                response = client.post(
                    "/support/requests",
                    json={
                        "sender": "  customer@example.com  ",
                        "subject": "Order delivery issue",
                        "body": "My order has not arrived yet.",
                        "email_id": "EMAIL001",
                        "thread_id": "THREAD001",
                    },
                )

        self.assertEqual(response.status_code, 202)
        body = response.json()
        self.assertEqual(body["status"], "queued")
        self.assertEqual(body["topic"], "customer-emails")
        self.assertTrue(body["request_id"])

        self.assertEqual(len(created_producers[0].sent), 1)
        topic, raw_value, raw_key = created_producers[0].sent[0]
        self.assertEqual(topic, "customer-emails")
        self.assertEqual(raw_key, body["request_id"].encode("utf-8"))

        published = json.loads(raw_value.decode("utf-8"))
        self.assertEqual(published["request_id"], body["request_id"])
        self.assertEqual(published["sender"], "customer@example.com")
        self.assertEqual(published["subject"], "Order delivery issue")
        self.assertEqual(published["body"], "My order has not arrived yet.")
        self.assertEqual(published["email_id"], "EMAIL001")
        self.assertEqual(published["thread_id"], "THREAD001")
        self.assertEqual(published["channel"], "api")
        self.assertIn("created_at", published)

    def test_post_support_request_rejects_blank_fields(self) -> None:
        with (
            patch("app.kafka.producer.AIOKafkaProducer", side_effect=FakeAIOKafkaProducer),
            patch("app.main.consume_emails", side_effect=_idle_consumer),
            patch("app.main.run_gmail_poller", side_effect=_idle_poller),
        ):
            with TestClient(app) as client:
                response = client.post(
                    "/support/requests",
                    json={
                        "sender": "   ",
                        "subject": "Help",
                        "body": "Details",
                    },
                )

        self.assertEqual(response.status_code, 422)

    def test_post_support_request_returns_503_on_kafka_error(self) -> None:
        def failing_factory(bootstrap_servers: str, value_serializer):
            producer = FakeAIOKafkaProducer(bootstrap_servers, value_serializer)
            producer.send_and_wait = AsyncMock(side_effect=KafkaError("broker down"))
            return producer

        with (
            patch("app.kafka.producer.AIOKafkaProducer", side_effect=failing_factory),
            patch("app.main.consume_emails", side_effect=_idle_consumer),
            patch("app.main.run_gmail_poller", side_effect=_idle_poller),
        ):
            with TestClient(app) as client:
                response = client.post(
                    "/support/requests",
                    json={
                        "sender": "customer@example.com",
                        "subject": "Order issue",
                        "body": "Need help.",
                    },
                )

        self.assertEqual(response.status_code, 503)
        self.assertEqual(response.json()["detail"], "Failed to publish support request to Kafka")


class PublishEmailHelperTests(unittest.IsolatedAsyncioTestCase):
    async def test_publish_email_uses_manager(self) -> None:
        created_producers: list[FakeAIOKafkaProducer] = []

        def fake_factory(bootstrap_servers: str, value_serializer):
            producer = FakeAIOKafkaProducer(bootstrap_servers, value_serializer)
            created_producers.append(producer)
            return producer

        with patch("app.kafka.producer.AIOKafkaProducer", side_effect=fake_factory):
            await publish_email({"email_id": "EMAIL001", "sender": "a@b.com"})

        self.assertEqual(len(created_producers), 1)
        self.assertTrue(created_producers[0].started)
        self.assertTrue(created_producers[0].stopped)
        self.assertEqual(len(created_producers[0].sent), 1)

    async def test_publish_before_start_raises(self) -> None:
        manager = KafkaProducerManager()
        with self.assertRaises(RuntimeError):
            await manager.publish({"hello": "world"})


if __name__ == "__main__":
    unittest.main()
