import asyncio
import logging
from datetime import datetime, timezone
from email.utils import parseaddr
from typing import Optional
from uuid import uuid4

from app import db
from app.config import settings
from app.gmail import (
    ESCALATED_LABEL,
    PROCESSED_LABEL,
    Gmail,
    get_body,
    get_headers,
    strip_quoted,
)
from app.guards import skip_reason
from app.kafka.producer import KafkaProducerManager
from app.schemas.support import SupportRequestEvent

logger = logging.getLogger(__name__)
TARGET_LABEL = "TEST"


def _record_skipped_event(message_id: str, reason: str) -> None:
    event = db.start_event(message_id)
    if event is not None:
        db.finish_event(event["id"], "skipped", {"reason": reason})


async def poll_gmail_once(
    gmail: Gmail,
    producer: KafkaProducerManager,
    max_results: int = 10,
    label: str = TARGET_LABEL,
) -> int:
    """Fetch unprocessed Gmail messages for the target label, guard, publish to Kafka, and mark processed."""
    message_ids = await asyncio.to_thread(gmail.list_new_message_ids, max_results, label)
    logger.info(
        "Gmail poll checked (address=%s, label=%s): %d new message(s) found",
        gmail.address,
        label,
        len(message_ids),
    )

    published_count = 0
    for message_id in reversed(message_ids):
        message = await asyncio.to_thread(gmail.get_message, message_id)
        headers = get_headers(message)
        thread_id = message.get("threadId") or message_id

        reason = skip_reason(message, headers, gmail.address)
        if reason is None:
            thread = await asyncio.to_thread(gmail.get_thread, thread_id)
            if gmail.is_escalated(thread):
                reason = "escalated thread"

        if reason:
            logger.info(
                "Skipping Gmail message (email_id=%s, thread_id=%s, reason=%s)",
                message_id,
                thread_id,
                reason,
            )
            await asyncio.to_thread(_record_skipped_event, message_id, reason)
            await asyncio.to_thread(gmail.add_label, message_id, PROCESSED_LABEL)
            continue

        sender = parseaddr(headers.get("from", ""))[1] or headers.get("from", "").strip() or "unknown"
        subject = headers.get("subject", "").strip() or "(no subject)"
        raw_body = get_body(message)
        body = strip_quoted(raw_body) or raw_body or "(empty)"

        event = SupportRequestEvent(
            request_id=str(uuid4()),
            email_id=message_id,
            thread_id=thread_id,
            sender=sender,
            subject=subject,
            body=body,
            channel="gmail",
            created_at=datetime.now(timezone.utc),
        )
        await producer.publish(event.model_dump(mode="json"), key=message_id)
        logger.info(
            "Published Gmail message to Kafka (email_id=%s, thread_id=%s, request_id=%s, sender=%s, subject=%r)",
            message_id,
            thread_id,
            event.request_id,
            sender,
            subject,
        )

        await asyncio.to_thread(gmail.add_label, message_id, PROCESSED_LABEL)
        logger.info("Labeled Gmail message as %s (email_id=%s)", PROCESSED_LABEL, message_id)
        published_count += 1

    return published_count


async def run_gmail_poller(producer: KafkaProducerManager) -> None:
    """Continuously poll Gmail on an interval and publish new emails to Kafka."""
    gmail: Optional[Gmail] = None
    interval = max(1, settings.poll_interval_seconds)

    try:
        while True:
            if gmail is None:
                try:
                    gmail = await asyncio.to_thread(Gmail)
                    logger.info(
                        "Gmail poller connected (address=%s, label=%s, interval=%ss, excluding=[%s, %s])",
                        gmail.address,
                        TARGET_LABEL,
                        interval,
                        PROCESSED_LABEL,
                        ESCALATED_LABEL,
                    )
                except Exception:
                    logger.exception(
                        "Failed to initialize Gmail client; retrying in %ss", interval
                    )
                    await asyncio.sleep(interval)
                    continue

            try:
                await poll_gmail_once(gmail, producer)
            except Exception:
                logger.exception("Error while polling Gmail; retrying in %ss", interval)

            await asyncio.sleep(interval)
    except asyncio.CancelledError:
        logger.info("Gmail poller stopped")
        raise
