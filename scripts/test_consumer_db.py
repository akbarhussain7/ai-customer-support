import json
import unittest
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

from app.kafka.consumer import consume_emails, process_email_event


class ProcessEmailEventTests(unittest.TestCase):
    def test_stores_api_request_using_request_id_fallback(self) -> None:
        payload = {
            "request_id": "req-123",
            "sender": "customer@example.com",
            "subject": "Where is my order?",
            "body": "Order #42 has not arrived.",
            "channel": "api",
        }

        with (
            patch("app.kafka.consumer.db.start_event", return_value={"id": 7, "attempts": 1}) as start_mock,
            patch("app.kafka.consumer.db.upsert_ticket", return_value=15) as upsert_mock,
            patch("app.kafka.consumer.db.save_message") as save_mock,
            patch("app.kafka.consumer.db.finish_event") as finish_mock,
            patch("app.kafka.consumer.db.fail_event") as fail_mock,
        ):
            outcome = process_email_event(payload)

        self.assertEqual(
            outcome,
            {
                "status": "processed",
                "event_id": 7,
                "ticket_id": 15,
                "message_id": "req-123",
            },
        )
        start_mock.assert_called_once_with("req-123")
        upsert_mock.assert_called_once_with("req-123", "customer@example.com", "Where is my order?")
        save_mock.assert_called_once_with(
            15, "req-123", "in", "customer@example.com", "Order #42 has not arrived."
        )
        finish_mock.assert_called_once_with(
            7,
            "processed",
            {"ticket_id": 15, "request_id": "req-123", "channel": "api"},
        )
        fail_mock.assert_not_called()

    def test_stores_email_with_explicit_email_and_thread_ids(self) -> None:
        payload = {
            "request_id": "req-456",
            "email_id": "gmail-msg-9",
            "thread_id": "gmail-thread-3",
            "sender": "alice@example.com",
            "subject": "Re: Refund",
            "body": "Thanks for checking.",
            "channel": "gmail",
        }

        with (
            patch("app.kafka.consumer.db.start_event", return_value={"id": 8, "attempts": 1}) as start_mock,
            patch("app.kafka.consumer.db.upsert_ticket", return_value=22) as upsert_mock,
            patch("app.kafka.consumer.db.save_message") as save_mock,
            patch("app.kafka.consumer.db.finish_event") as finish_mock,
        ):
            outcome = process_email_event(payload)

        self.assertEqual(outcome["ticket_id"], 22)
        start_mock.assert_called_once_with("gmail-msg-9")
        upsert_mock.assert_called_once_with("gmail-thread-3", "alice@example.com", "Re: Refund")
        save_mock.assert_called_once_with(
            22, "gmail-msg-9", "in", "alice@example.com", "Thanks for checking."
        )
        finish_mock.assert_called_once()

    def test_skips_duplicate_when_start_event_returns_none(self) -> None:
        with (
            patch("app.kafka.consumer.db.start_event", return_value=None),
            patch("app.kafka.consumer.db.upsert_ticket") as upsert_mock,
            patch("app.kafka.consumer.db.save_message") as save_mock,
            patch("app.kafka.consumer.db.finish_event") as finish_mock,
        ):
            outcome = process_email_event({"email_id": "EMAIL001", "sender": "a@b.com"})

        self.assertEqual(outcome, {"status": "skipped", "message_id": "EMAIL001"})
        upsert_mock.assert_not_called()
        save_mock.assert_not_called()
        finish_mock.assert_not_called()

    def test_records_failure_when_db_save_raises(self) -> None:
        with (
            patch("app.kafka.consumer.db.start_event", return_value={"id": 9, "attempts": 1}),
            patch("app.kafka.consumer.db.upsert_ticket", return_value=30),
            patch("app.kafka.consumer.db.save_message", side_effect=RuntimeError("db write failed")),
            patch("app.kafka.consumer.db.finish_event") as finish_mock,
            patch("app.kafka.consumer.db.fail_event") as fail_mock,
        ):
            with self.assertRaises(RuntimeError):
                process_email_event({"email_id": "EMAIL002", "sender": "a@b.com", "body": "Hi"})

        finish_mock.assert_not_called()
        fail_mock.assert_called_once_with(9, "db write failed")

    def test_raises_when_missing_message_identifier(self) -> None:
        with self.assertRaises(ValueError):
            process_email_event({"sender": "a@b.com", "subject": "Hi", "body": "No ID"})

    def test_api_published_payload_links_cleanly_to_consumer_db(self) -> None:
        import asyncio
        from fastapi.testclient import TestClient
        from app.main import app

        sent_bytes: list[bytes] = []

        async def idle_consumer() -> None:
            await asyncio.Future()

        async def idle_poller(_producer) -> None:
            await asyncio.Future()

        class CapturingProducer:
            def __init__(self, bootstrap_servers: str, value_serializer) -> None:
                self.value_serializer = value_serializer

            async def start(self) -> None:
                pass

            async def stop(self) -> None:
                pass

            async def send_and_wait(self, topic: str, value: dict, key=None) -> None:
                sent_bytes.append(self.value_serializer(value))

        with (
            patch("app.kafka.producer.AIOKafkaProducer", side_effect=CapturingProducer),
            patch("app.main.consume_emails", side_effect=idle_consumer),
            patch("app.main.run_gmail_poller", side_effect=idle_poller),
        ):
            with TestClient(app) as client:
                response = client.post(
                    "/support/requests",
                    json={
                        "sender": "linked@example.com",
                        "subject": "Linked flow check",
                        "body": "Testing API -> Kafka -> DB.",
                    },
                )

        self.assertEqual(response.status_code, 202)
        request_id = response.json()["request_id"]
        published_event = json.loads(sent_bytes[0].decode("utf-8"))

        with (
            patch("app.kafka.consumer.db.start_event", return_value={"id": 11, "attempts": 1}) as start_mock,
            patch("app.kafka.consumer.db.upsert_ticket", return_value=44) as upsert_mock,
            patch("app.kafka.consumer.db.save_message") as save_mock,
            patch("app.kafka.consumer.db.finish_event") as finish_mock,
            self.assertLogs("app.kafka.consumer", level="INFO") as captured,
        ):
            outcome = process_email_event(published_event)

        self.assertTrue(
            any("Populated DB from Kafka event" in entry for entry in captured.output)
        )

        self.assertEqual(outcome["status"], "processed")
        start_mock.assert_called_once_with(request_id)
        upsert_mock.assert_called_once_with(request_id, "linked@example.com", "Linked flow check")
        save_mock.assert_called_once_with(
            44, request_id, "in", "linked@example.com", "Testing API -> Kafka -> DB."
        )
        finish_mock.assert_called_once_with(
            11,
            "processed",
            {"ticket_id": 44, "request_id": request_id, "channel": "api"},
        )


class FakeConsumer:
    def __init__(self, messages: list[bytes]) -> None:
        self._messages = [SimpleNamespace(value=raw) for raw in messages]
        self.started = False
        self.stopped = False
        self.commit = AsyncMock()

    async def start(self) -> None:
        self.started = True

    async def stop(self) -> None:
        self.stopped = True

    def __aiter__(self):
        self._iter = iter(self._messages)
        return self

    async def __anext__(self):
        try:
            return next(self._iter)
        except StopIteration as exc:
            raise StopAsyncIteration from exc


class ConsumeEmailsLoopTests(unittest.IsolatedAsyncioTestCase):
    async def test_consume_emails_processes_and_commits_messages(self) -> None:
        valid_payload = json.dumps(
            {
                "request_id": "req-99",
                "sender": "bob@example.com",
                "subject": "Support",
                "body": "Hello",
            }
        ).encode("utf-8")
        fake_consumer = FakeConsumer([b"not-json", valid_payload])

        with (
            patch("app.kafka.consumer.AIOKafkaConsumer", return_value=fake_consumer),
            patch(
                "app.kafka.consumer.process_email_event",
                MagicMock(return_value={"status": "processed", "event_id": 1, "ticket_id": 2, "message_id": "req-99"}),
            ) as process_mock,
            self.assertLogs("app.kafka.consumer", level="INFO") as captured,
        ):
            await consume_emails()

        self.assertTrue(fake_consumer.started)
        self.assertTrue(fake_consumer.stopped)
        process_mock.assert_called_once()
        self.assertEqual(fake_consumer.commit.await_count, 2)
        self.assertTrue(any("Consumed Kafka message" in entry for entry in captured.output))


if __name__ == "__main__":
    unittest.main()
