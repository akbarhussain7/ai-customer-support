import logging
from datetime import datetime, timezone
from uuid import uuid4

from aiokafka.errors import KafkaError
from fastapi import APIRouter, Depends, HTTPException, Request, status

from app.kafka.producer import KafkaProducerManager
from app.schemas.support import (
    SupportRequestAccepted,
    SupportRequestCreate,
    SupportRequestEvent,
)

logger = logging.getLogger(__name__)
router = APIRouter(prefix="/support", tags=["support"])


def get_kafka_producer(request: Request) -> KafkaProducerManager:
    """Return the lifespan-managed Kafka producer from FastAPI application state."""
    producer = getattr(request.app.state, "kafka_producer", None)
    if producer is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Kafka producer is unavailable",
        )
    return producer


@router.post(
    "/requests",
    response_model=SupportRequestAccepted,
    status_code=status.HTTP_202_ACCEPTED,
)
async def submit_support_request(
    payload: SupportRequestCreate,
    producer: KafkaProducerManager = Depends(get_kafka_producer),
) -> SupportRequestAccepted:
    """Validate an incoming support request and publish it to Kafka."""
    request_id = str(uuid4())
    event = SupportRequestEvent(
        request_id=request_id,
        email_id=payload.email_id,
        thread_id=payload.thread_id,
        sender=payload.sender,
        subject=payload.subject,
        body=payload.body,
        channel=payload.channel,
        created_at=datetime.now(timezone.utc),
    )

    try:
        await producer.publish(event.model_dump(mode="json"), key=request_id)
    except (KafkaError, RuntimeError) as exc:
        logger.exception("Failed to publish support request to Kafka (request_id=%s)", request_id)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Failed to publish support request to Kafka",
        ) from exc

    logger.info(
        "Published support request to Kafka (request_id=%s, topic=%s, sender=%s)",
        request_id,
        producer.default_topic,
        payload.sender,
    )
    return SupportRequestAccepted(
        request_id=request_id,
        status="queued",
        topic=producer.default_topic,
    )
