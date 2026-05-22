"""FastAPI application entry point for the distributed message queue."""

import os
import sys
from pathlib import Path

from fastapi import FastAPI

from message_queue.routes import router

# Make monitoring/ importable when running from project root
_PROJECT_ROOT = Path(__file__).resolve().parents[2]
_MONITORING_DIR = _PROJECT_ROOT / "monitoring"
if _MONITORING_DIR.exists() and str(_MONITORING_DIR) not in sys.path:
    sys.path.insert(0, str(_MONITORING_DIR))

app = FastAPI(
    title="distributed-message-queue",
    description="A Kafka-like distributed message queue supporting topic partitioning, "
    "consistent hashing, at-least-once delivery, back-pressure, and checkpointing.",
    version="0.1.0",
)

app.include_router(router)


@app.get("/health")
async def health_check() -> dict:
    """Basic health check endpoint."""
    return {"status": "healthy", "version": "0.1.0"}


# Wire observability (Prometheus /metrics, /ready, request middleware).
# Safe no-op if module not on path.
try:
    from observability import install_observability  # type: ignore

    install_observability(app, service_name="distributed-message-queue")
except Exception as _exc:  # pragma: no cover
    # Observability is optional; the app must still boot without it.
    import logging

    logging.getLogger(__name__).warning("observability not installed: %s", _exc)


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8000")))
