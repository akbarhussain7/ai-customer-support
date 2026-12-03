import asyncio
import json
import logging
from typing import Any, Optional

from aiokafka import AIOKafkaConsumer

from app import db
from app.config import settings
from app.gmail import Gmail, get_headers
from app.guards import skip_reason

logger = logging.getLogger(__name__)

ACKNOWLEDGEMENT = """Hi,
Thanks for your email. We received your message and will get back to you soon.
Akbar Hussain and Team"""


def process_email_event(
    email: dict[str, Any], gmail: Optional[Gmail] = None
) -> dict[str, Any]:
    """Claim an incoming event, store ticket/messages, and acknowledge Gmail messages."""
    message_id = email.get("email_id") or email.get("request_id")
    if not isinstance(message_id, str) or not message_id.strip():
        raise ValueError("Incoming Kafka event must include a non-empty 'email_id' or 'request_id'")

    message_id = message_id.strip()
    raw_thread_id = email.get("thread_id")
    thread_id = (
        raw_thread_id.strip()
        if isinstance(raw_thread_id, str) and raw_thread_id.strip()
        else message_id
    )
    sender = str(email.get("sender") or "")
    subject = str(email.get("subject") or "")
    body = str(email.get("body") or "")

    event = db.start_event(message_id)
    if event is None:
        logger.info("Skipped duplicate/already-handled event (message_id=%s)", message_id)
        return {"status": "skipped", "message_id": message_id}

    event_id = event["id"]
    try:
        gmail_message = None
        if email.get("channel") == "gmail" and gmail is not None:
            gmail_message = gmail.get_message(message_id)
            reason = skip_reason(gmail_message, get_headers(gmail_message), gmail.address)
            if reason:
                db.finish_event(event_id, "skipped", {"reason": reason})
                logger.info(
                    "Skipped Gmail event by guard (event_id=%s, message_id=%s, reason=%s)",
                    event_id,
                    message_id,
                    reason,
                )
                return {"status": "skipped", "message_id": message_id, "reason": reason}

        ticket_id = db.upsert_ticket(thread_id, sender, subject)
        db.save_message(ticket_id, message_id, "in", sender, body)
        result: dict[str, Any] = {
            "ticket_id": ticket_id,
            "request_id": email.get("request_id"),
            "channel": email.get("channel"),
        }

        if gmail_message is not None and gmail is not None:
            sent = gmail.send_reply(gmail_message, ACKNOWLEDGEMENT)
            db.save_message(ticket_id, sent["id"], "out", gmail.address, ACKNOWLEDGEMENT)
            db.update_ticket(ticket_id, "answered")
            result["action"] = "acknowledged"
            result["reply_message_id"] = sent["id"]
            logger.info(
                "Sent acknowledgement reply and updated DB (event_id=%s, ticket_id=%s, message_id=%s, reply_message_id=%s, status=answered)",
                event_id,
                ticket_id,
                message_id,
                sent["id"],
            )
        else:
            logger.info(
                "Populated DB from Kafka event (event_id=%s, ticket_id=%s, message_id=%s, thread_id=%s, status=processed)",
                event_id,
                ticket_id,
                message_id,
                thread_id,
            )

        db.finish_event(event_id, "processed", result)
        return {
            "status": "processed",
            "event_id": event_id,
            "ticket_id": ticket_id,
            "message_id": message_id,
            **({"action": result["action"]} if "action" in result else {}),
        }
    except Exception as exc:
        logger.exception(
            "Failed to store Kafka event in DB (event_id=%s, message_id=%s)",
            event_id,
            message_id,
        )
        try:
            db.fail_event(event_id, str(exc))
        except Exception:
            logger.exception("Failed to record error status for event_id=%s", event_id)
        raise


async def consume_emails(gmail: Optional[Gmail] = None) -> None:
    consumer = AIOKafkaConsumer(
        settings.kafka_requests_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id=settings.kafka_consumer_group,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )

    gmail_client = gmail
    await consumer.start()
    logger.info(
        "Kafka consumer started (topic=%s, group_id=%s, bootstrap_servers=%s)",
        settings.kafka_requests_topic,
        settings.kafka_consumer_group,
        settings.kafka_bootstrap_servers,
    )

    try:
        async for message in consumer:
            topic = getattr(message, "topic", settings.kafka_requests_topic)
            partition = getattr(message, "partition", "?")
            offset = getattr(message, "offset", "?")

            try:
                email = json.loads(message.value.decode("utf-8"))
            except (AttributeError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                logger.warning(
                    "Skipping invalid JSON Kafka message (topic=%s, partition=%s, offset=%s): %s",
                    topic,
                    partition,
                    offset,
                    exc,
                )
                await consumer.commit()
                continue

            if not isinstance(email, dict):
                logger.warning(
                    "Skipping non-object Kafka payload (topic=%s, partition=%s, offset=%s)",
                    topic,
                    partition,
                    offset,
                )
                await consumer.commit()
                continue

            logger.info(
                "Consumed Kafka message (topic=%s, partition=%s, offset=%s, request_id=%s, email_id=%s, sender=%s, subject=%r)",
                topic,
                partition,
                offset,
                email.get("request_id"),
                email.get("email_id"),
                email.get("sender"),
                email.get("subject"),
            )

            try:
                if email.get("channel") == "gmail" and gmail_client is None:
                    gmail_client = await asyncio.to_thread(Gmail)
                await asyncio.to_thread(process_email_event, email, gmail_client)
            except ValueError as exc:
                logger.warning(
                    "Skipping malformed support event (topic=%s, partition=%s, offset=%s): %s",
                    topic,
                    partition,
                    offset,
                    exc,
                )
                await consumer.commit()
                continue
            except Exception:
                logger.exception(
                    "Database error while processing Kafka message (topic=%s, partition=%s, offset=%s); offset not committed",
                    topic,
                    partition,
                    offset,
                )
                await asyncio.sleep(1)
                continue

            await consumer.commit()
    finally:
        await consumer.stop()
        logger.info("Kafka consumer stopped")


if __name__ == "__main__":
    asyncio.run(consume_emails())