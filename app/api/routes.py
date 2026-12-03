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
        sender=payload.sender,
        subject=payload.subject,
        body=payload.body,
        channel=payload.channel,
        created_at=datetime.now(timezone.utc),
    )

    try:
        await producer.publish(event.model_dump(mode="json"), key=request_id)
    except (KafkaError, RuntimeError) as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Failed to publish support request to Kafka",
        ) from exc

    return SupportRequestAccepted(
        request_id=request_id,
        status="queued",
        topic=producer.default_topic,
    )
