import asyncio
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.routes import router as support_router
from app.config import settings
from app.kafka.consumer import consume_emails
from app.kafka.producer import KafkaProducerManager
from app.services.gmail_poller import run_gmail_poller

logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(application: FastAPI):
    producer = KafkaProducerManager()
    await producer.start()
    logger.info(
        "Kafka producer started (topic=%s, bootstrap_servers=%s)",
        producer.default_topic,
        producer.bootstrap_servers,
    )
    consumer_task = asyncio.create_task(consume_emails())
    logger.info("Kafka consumer background task started")

    poller_task = None
    if settings.gmail_poll_enabled:
        poller_task = asyncio.create_task(run_gmail_poller(producer))
        logger.info("Gmail poller background task started")

    application.state.kafka_producer = producer
    application.state.kafka_consumer_task = consumer_task
    application.state.gmail_poller_task = poller_task
    try:
        yield
    finally:
        logger.info("Shutting down Gmail poller, Kafka consumer, and producer")
        for task in (poller_task, consumer_task):
            if task is not None:
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
        await producer.stop()


app = FastAPI(title="AI customer support", lifespan=lifespan)
app.include_router(support_router)


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app.main:app", host="127.0.0.1", port=8000, reload=True)
