from contextlib import asynccontextmanager

from fastapi import FastAPI

from app.api.routes import router as support_router
from app.kafka.producer import KafkaProducerManager


@asynccontextmanager
async def lifespan(application: FastAPI):
    producer = KafkaProducerManager()
    await producer.start()
    application.state.kafka_producer = producer
    try:
        yield
    finally:
        await producer.stop()


app = FastAPI(title="AI customer support", lifespan=lifespan)
app.include_router(support_router)


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}