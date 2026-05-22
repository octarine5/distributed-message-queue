"""FastAPI routes for the distributed message queue."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, Field

from message_queue.broker import Broker

router = APIRouter()

# Module-level broker instance used by all routes
_broker = Broker(broker_id="broker-0")


def get_broker() -> Broker:
    return _broker


# ------------------------------------------------------------------
# Request / response schemas
# ------------------------------------------------------------------

class CreateTopicRequest(BaseModel):
    topic_id: str
    partition_count: int = Field(default=6, ge=1)
    replication_factor: int = Field(default=1, ge=1)


class PublishRequest(BaseModel):
    value: str
    key: str | None = None
    headers: dict[str, str] = Field(default_factory=dict)


class CommitRequest(BaseModel):
    partition_id: int
    offset: int


class SubscribeRequest(BaseModel):
    consumer_id: str | None = None


# ------------------------------------------------------------------
# Topic endpoints
# ------------------------------------------------------------------

@router.post("/topics", status_code=201)
async def create_topic(req: CreateTopicRequest) -> dict[str, Any]:
    broker = get_broker()
    try:
        result = broker.create_topic(
            topic_id=req.topic_id,
            partition_count=req.partition_count,
            replication_factor=req.replication_factor,
        )
        return result
    except ValueError as exc:
        raise HTTPException(status_code=409, detail=str(exc))


@router.get("/topics")
async def list_topics() -> list[dict[str, Any]]:
    return get_broker().list_topics()


@router.delete("/topics/{topic_id}")
async def delete_topic(topic_id: str) -> dict[str, Any]:
    try:
        return get_broker().delete_topic(topic_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))


# ------------------------------------------------------------------
# Publish / subscribe / poll / commit
# ------------------------------------------------------------------

@router.post("/publish/{topic_id}")
async def publish(topic_id: str, req: PublishRequest) -> dict[str, Any]:
    broker = get_broker()
    try:
        offset = broker.publish(
            topic_id=topic_id,
            value=req.value.encode("utf-8"),
            key=req.key,
            headers=req.headers,
        )
        return {"topic_id": topic_id, "offset": offset}
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))


@router.post("/subscribe/{topic_id}/{group_id}")
async def subscribe(topic_id: str, group_id: str, req: SubscribeRequest | None = None) -> dict[str, Any]:
    broker = get_broker()
    consumer_id = req.consumer_id if req else None
    try:
        return broker.subscribe(topic_id, group_id, consumer_id=consumer_id)
    except KeyError as exc:
        raise HTTPException(status_code=404, detail=str(exc))


@router.post("/poll/{topic_id}/{group_id}")
async def poll(topic_id: str, group_id: str, max_messages: int = 10) -> list[dict[str, Any]]:
    return get_broker().poll(topic_id, group_id, max_messages=max_messages)


@router.post("/commit/{topic_id}/{group_id}")
async def commit_offset(topic_id: str, group_id: str, req: CommitRequest) -> dict[str, str]:
    get_broker().commit(topic_id, group_id, req.partition_id, req.offset)
    return {"status": "committed"}


# ------------------------------------------------------------------
# Metrics
# ------------------------------------------------------------------

@router.get("/broker/metrics")
async def broker_metrics() -> dict[str, Any]:
    """Broker-internal metrics (queue depth, lag, etc.).

    Note: Prometheus scrape endpoint is /metrics (installed by observability).
    """
    return get_broker().metrics
