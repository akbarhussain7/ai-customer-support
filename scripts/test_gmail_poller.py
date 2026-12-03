import base64
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

from app.ai.schemas import Decision
from app.gmail import ESCALATED_LABEL, PROCESSED_LABEL, Gmail
from app.guards import skip_reason
from app.kafka.consumer import process_email_event
from app.services.gmail_poller import poll_gmail_once


def _make_gmail_message(
    msg_id: str,
    thread_id: str,
    sender: str,
    subject: str,
    body: str,
    extra_headers: list[dict[str, str]] = None,
    label_ids: list[str] = None,
) -> dict:
    encoded = base64.urlsafe_b64encode(body.encode("utf-8")).decode("ascii")
    headers = [
        {"name": "From", "value": sender},
        {"name": "Subject", "value": subject},
        {"name": "Message-ID", "value": f"<{msg_id}@example.com>"},
    ]
    if extra_headers:
        headers.extend(extra_headers)
    return {
        "id": msg_id,
        "threadId": thread_id,
        "labelIds": label_ids or ["INBOX"],
        "payload": {
            "headers": headers,
            "mimeType": "text/plain",
            "body": {"data": encoded},
        },
    }


class GmailPollerTests(unittest.IsolatedAsyncioTestCase):
    async def test_poll_gmail_once_publishes_oldest_first_labels_and_links_to_db(self) -> None:
        gmail = MagicMock()
        gmail.address = "support@example.com"
        gmail.list_new_message_ids.return_value = ["msg-2", "msg-1"]
        gmail.is_escalated.return_value = False
        messages = {
            "msg-1": _make_gmail_message(
                "msg-1", "thread-10", "Customer <c1@example.com>", "First issue", "Order missing"
            ),
            "msg-2": _make_gmail_message(
                "msg-2", "thread-10", "Customer <c1@example.com>", "Re: First issue", "Any update?"
            ),
        }
        gmail.get_message.side_effect = lambda mid: messages[mid]

        producer = MagicMock()
        producer.publish = AsyncMock()

        with self.assertLogs("app.services.gmail_poller", level="INFO") as captured:
            count = await poll_gmail_once(gmail, producer)

        self.assertEqual(count, 2)
        gmail.list_new_message_ids.assert_called_once_with(10, "TEST")
        self.assertEqual(producer.publish.await_count, 2)

        first_event = producer.publish.await_args_list[0].args[0]
        second_event = producer.publish.await_args_list[1].args[0]
        self.assertEqual(first_event["email_id"], "msg-1")
        self.assertEqual(first_event["thread_id"], "thread-10")
        self.assertEqual(first_event["sender"], "c1@example.com")
        self.assertEqual(first_event["channel"], "gmail")
        self.assertEqual(first_event["body"], "Order missing")
        self.assertEqual(second_event["email_id"], "msg-2")

        gmail.add_label.assert_any_call("msg-1", PROCESSED_LABEL)
        gmail.add_label.assert_any_call("msg-2", PROCESSED_LABEL)
        self.assertTrue(
            any("Published Gmail message to Kafka" in entry for entry in captured.output)
        )

        gmail.get_thread.return_value = {"messages": [messages["msg-1"]]}
        gmail.send_reply.return_value = {"id": "sent-1"}
        ai_decision = Decision(
            action="reply",
            section="paddle-boards",
            reply="Inflate to 12 to 15 PSI.\nHarbor & Pine support",
            reason="Answered from paddle-boards",
        )
        with (
            patch("app.kafka.consumer.decide", return_value=ai_decision) as decide_mock,
            patch("app.kafka.consumer.db.start_event", return_value={"id": 1, "attempts": 1}),
            patch("app.kafka.consumer.db.upsert_ticket", return_value=50) as upsert_mock,
            patch("app.kafka.consumer.db.save_message") as save_mock,
            patch("app.kafka.consumer.db.update_ticket") as update_mock,
            patch("app.kafka.consumer.db.finish_event") as finish_mock,
        ):
            outcome = process_email_event(first_event, gmail=gmail)

        self.assertEqual(outcome["status"], "processed")
        self.assertEqual(outcome["action"], "reply")
        decide_mock.assert_called_once()
        upsert_mock.assert_called_once_with("thread-10", "c1@example.com", "First issue")
        save_mock.assert_any_call(50, "msg-1", "in", "c1@example.com", "Order missing")
        gmail.send_reply.assert_called_once_with(messages["msg-1"], ai_decision.reply)
        save_mock.assert_any_call(50, "sent-1", "out", "support@example.com", ai_decision.reply)
        update_mock.assert_called_once_with(50, "answered", "paddle-boards")
        finish_mock.assert_called_once_with(
            1,
            "processed",
            {
                "ticket_id": 50,
                "request_id": first_event["request_id"],
                "channel": "gmail",
                "reply_message_id": "sent-1",
                **ai_decision.model_dump(),
            },
        )

    async def test_process_email_event_escalates_and_skips_already_escalated(self) -> None:
        msg = _make_gmail_message(
            "msg-e1", "thread-e1", "c2@example.com", "Damaged frame", "Frame is cracked"
        )
        gmail = MagicMock()
        gmail.address = "support@example.com"
        gmail.get_message.return_value = msg
        gmail.get_thread.return_value = {"messages": [msg]}
        gmail.is_escalated.return_value = False
        gmail.send_reply.return_value = {"id": "sent-e1"}

        escalation = Decision(
            action="escalate",
            section="shelving",
            reply="We received your message and a colleague will reply within one business day.",
            reason="Next step: full-replacement",
            proposed_action="full-replacement",
        )
        event_payload = {
            "request_id": "req-e1",
            "email_id": "msg-e1",
            "thread_id": "thread-e1",
            "sender": "c2@example.com",
            "subject": "Damaged frame",
            "body": "Frame is cracked",
            "channel": "gmail",
        }

        with (
            patch("app.kafka.consumer.decide", return_value=escalation),
            patch("app.kafka.consumer.db.start_event", return_value={"id": 2, "attempts": 1}),
            patch("app.kafka.consumer.db.upsert_ticket", return_value=60),
            patch("app.kafka.consumer.db.save_message") as save_mock,
            patch("app.kafka.consumer.db.update_ticket") as update_mock,
            patch("app.kafka.consumer.db.finish_event") as finish_mock,
        ):
            outcome = process_email_event(event_payload, gmail=gmail)

        self.assertEqual(outcome["action"], "escalate")
        gmail.send_reply.assert_called_once_with(msg, escalation.reply)
        save_mock.assert_any_call(60, "sent-e1", "out", "support@example.com", escalation.reply)
        gmail.add_label.assert_called_once_with("msg-e1", ESCALATED_LABEL)
        update_mock.assert_called_once_with(60, "escalated", "shelving", "full-replacement")
        finish_mock.assert_called_once()

        # If a follow-up arrives on an already escalated thread, consumer skips it
        gmail.reset_mock()
        gmail.get_message.return_value = msg
        gmail.get_thread.return_value = {"messages": [msg]}
        gmail.is_escalated.return_value = True
        with (
            patch("app.kafka.consumer.decide") as decide_mock,
            patch("app.kafka.consumer.db.start_event", return_value={"id": 3, "attempts": 1}),
            patch("app.kafka.consumer.db.finish_event") as finish_mock,
        ):
            skipped = process_email_event(event_payload, gmail=gmail)

        self.assertEqual(skipped, {"status": "skipped", "message_id": "msg-e1", "reason": "thread is escalated"})
        decide_mock.assert_not_called()
        gmail.send_reply.assert_not_called()
        finish_mock.assert_called_once_with(3, "skipped", {"reason": "thread is escalated"})

    async def test_poll_gmail_once_does_not_label_if_kafka_publish_fails(self) -> None:
        gmail = MagicMock()
        gmail.address = "support@example.com"
        gmail.list_new_message_ids.return_value = ["msg-99"]
        gmail.is_escalated.return_value = False
        gmail.get_message.return_value = _make_gmail_message(
            "msg-99", "thread-99", "user@example.com", "Help", "Body"
        )

        producer = MagicMock()
        producer.publish = AsyncMock(side_effect=RuntimeError("kafka down"))

        with self.assertRaises(RuntimeError):
            await poll_gmail_once(gmail, producer)

        gmail.add_label.assert_not_called()

    async def test_poll_gmail_once_skips_escalated_thread(self) -> None:
        gmail = MagicMock()
        gmail.address = "support@example.com"
        gmail.list_new_message_ids.return_value = ["msg-esc"]
        gmail.is_escalated.return_value = True
        gmail.get_message.return_value = _make_gmail_message(
            "msg-esc", "thread-esc", "user@example.com", "Escalated", "Follow-up"
        )

        producer = MagicMock()
        producer.publish = AsyncMock()

        with (
            patch("app.services.gmail_poller.db.start_event", return_value={"id": 10, "attempts": 1}),
            patch("app.services.gmail_poller.db.finish_event") as finish_mock,
        ):
            count = await poll_gmail_once(gmail, producer)

        self.assertEqual(count, 0)
        producer.publish.assert_not_called()
        finish_mock.assert_called_once_with(10, "skipped", {"reason": "escalated thread"})
        gmail.add_label.assert_called_once_with("msg-esc", PROCESSED_LABEL)

    async def test_poll_gmail_once_skips_guarded_messages_and_records_skipped(self) -> None:
        gmail = MagicMock()
        gmail.address = "support@example.com"
        gmail.list_new_message_ids.return_value = ["msg-auto", "msg-own"]
        gmail.is_escalated.return_value = False
        messages = {
            "msg-own": _make_gmail_message(
                "msg-own", "t1", "Support <support@example.com>", "Self", "Loop"
            ),
            "msg-auto": _make_gmail_message(
                "msg-auto",
                "t2",
                "noreply@example.com",
                "Out of office",
                "Away",
                extra_headers=[{"name": "Auto-Submitted", "value": "auto-replied"}],
            ),
        }
        gmail.get_message.side_effect = lambda mid: messages[mid]

        producer = MagicMock()
        producer.publish = AsyncMock()

        with (
            patch(
                "app.services.gmail_poller.db.start_event",
                side_effect=[{"id": 21, "attempts": 1}, {"id": 22, "attempts": 1}],
            ),
            patch("app.services.gmail_poller.db.finish_event") as finish_mock,
        ):
            count = await poll_gmail_once(gmail, producer)

        self.assertEqual(count, 0)
        producer.publish.assert_not_called()
        finish_mock.assert_any_call(21, "skipped", {"reason": "from our own address"})
        finish_mock.assert_any_call(22, "skipped", {"reason": "auto-submitted: auto-replied"})
        gmail.add_label.assert_any_call("msg-own", PROCESSED_LABEL)
        gmail.add_label.assert_any_call("msg-auto", PROCESSED_LABEL)


class GuardsTests(unittest.TestCase):
    def test_skip_reason_checks_sent_own_auto_and_bulk(self) -> None:
        self.assertEqual(
            skip_reason({"labelIds": ["SENT"]}, {"from": "a@b.com"}, "bot@b.com"),
            "sent by us",
        )
        self.assertEqual(
            skip_reason({"labelIds": []}, {"from": "Bot <bot@b.com>"}, "bot@b.com"),
            "from our own address",
        )
        self.assertEqual(
            skip_reason({"labelIds": []}, {"from": "a@b.com", "auto-submitted": "auto-generated"}, "bot@b.com"),
            "auto-submitted: auto-generated",
        )
        self.assertEqual(
            skip_reason({"labelIds": []}, {"from": "a@b.com", "precedence": "bulk"}, "bot@b.com"),
            "bulk or list mail",
        )
        self.assertIsNone(
            skip_reason({"labelIds": ["INBOX"]}, {"from": "customer@b.com"}, "bot@b.com")
        )


class GmailLabelQueryTests(unittest.TestCase):
    def test_list_new_message_ids_excludes_processed_and_escalated_labels(self) -> None:
        gmail = Gmail.__new__(Gmail)
        gmail.label_ids = {
            "TEST": "Label_1",
            PROCESSED_LABEL: "Label_2",
            ESCALATED_LABEL: "Label_3",
        }
        gmail.users = MagicMock()
        gmail.users.messages.return_value.list.return_value.execute.return_value = {
            "messages": [{"id": "m1"}]
        }

        self.assertEqual(gmail.list_new_message_ids(max_results=5, label="TEST"), ["m1"])
        gmail.users.messages.return_value.list.assert_called_with(
            userId="me",
            maxResults=5,
            labelIds=["Label_1"],
            q=f"-label:{PROCESSED_LABEL} -label:{ESCALATED_LABEL}",
        )

        self.assertEqual(gmail.list_new_message_ids(max_results=5), ["m1"])
        gmail.users.messages.return_value.list.assert_called_with(
            userId="me",
            maxResults=5,
            q=f"in:inbox -label:{PROCESSED_LABEL} -label:{ESCALATED_LABEL}",
        )


if __name__ == "__main__":
    unittest.main()
