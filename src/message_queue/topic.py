"""Topic and topic registry management for the distributed message queue."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from typing import Any


@dataclass
class Topic:
    """Represents a message queue topic with partitioning and replication config."""

    topic_id: str
    partition_count: int = 6
    replication_factor: int = 3
    retention_days: int = 7
    config: dict[str, Any] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)

    def __post_init__(self) -> None:
        if self.partition_count < 1:
            raise ValueError("partition_count must be >= 1")
        if self.replication_factor < 1:
            raise ValueError("replication_factor must be >= 1")
        if self.retention_days < 1:
            raise ValueError("retention_days must be >= 1")

    def to_dict(self) -> dict[str, Any]:
        return {
            "topic_id": self.topic_id,
            "partition_count": self.partition_count,
            "replication_factor": self.replication_factor,
            "retention_days": self.retention_days,
            "config": self.config,
            "created_at": self.created_at,
        }


class TopicRegistry:
    """Manages creation, deletion, and listing of topics with metadata."""

    def __init__(self) -> None:
        self._topics: dict[str, Topic] = {}

    def create_topic(
        self,
        topic_id: str,
        partition_count: int = 6,
        replication_factor: int = 3,
        retention_days: int = 7,
        config: dict[str, Any] | None = None,
    ) -> Topic:
        """Create a new topic. Raises ValueError if topic already exists."""
        if topic_id in self._topics:
            raise ValueError(f"Topic '{topic_id}' already exists")

        topic = Topic(
            topic_id=topic_id,
            partition_count=partition_count,
            replication_factor=replication_factor,
            retention_days=retention_days,
            config=config or {},
        )
        self._topics[topic_id] = topic
        return topic

    def delete_topic(self, topic_id: str) -> Topic:
        """Delete a topic. Raises KeyError if topic does not exist."""
        if topic_id not in self._topics:
            raise KeyError(f"Topic '{topic_id}' does not exist")
        return self._topics.pop(topic_id)

    def get_topic(self, topic_id: str) -> Topic:
        """Retrieve a topic by ID. Raises KeyError if not found."""
        if topic_id not in self._topics:
            raise KeyError(f"Topic '{topic_id}' does not exist")
        return self._topics[topic_id]

    def list_topics(self) -> list[Topic]:
        """Return all registered topics."""
        return list(self._topics.values())

    def exists(self, topic_id: str) -> bool:
        return topic_id in self._topics

    @property
    def count(self) -> int:
        return len(self._topics)
