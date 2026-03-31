"""FastAPI application entry point for the distributed message queue."""

from fastapi import FastAPI

from message_queue.routes import router

app = FastAPI(
    title="Distributed Message Queue",
    description="A Kafka-like distributed message queue supporting topic partitioning, "
    "consistent hashing, at-least-once delivery, back-pressure, and checkpointing.",
    version="0.1.0",
)

app.include_router(router)


@app.get("/health")
async def health_check() -> dict:
    """Basic health check endpoint."""
    return {"status": "healthy", "version": "0.1.0"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=8000)
