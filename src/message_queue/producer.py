"""Producer for publishing messages to topics with delivery guarantees."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from message_queue.partition import Message, PartitionManager


class AcknowledgementMode(Enum):
    """Controls the durability guarantee for published messages."""

    FIRE_AND_FORGET = 0  # No acknowledgement; fastest but may lose messages
    LEADER_ACK = 1  # Leader writes to its log before acking
    ALL_REPLICAS_ACK = 2  # All in-sync replicas must acknowledge


@dataclass
class MessageBatch:
    """Accumulates messages for efficient batch publishing."""

    topic_id: str
    messages: list[Message] = field(default_factory=list)
    created_at: float = field(default_factory=time.time)
    max_size: int = 100
    max_linger_ms: float = 50.0

    @property
    def is_full(self) -> bool:
        return len(self.messages) >= self.max_size

    @property
    def is_expired(self) -> bool:
        elapsed_ms = (time.time() - self.created_at) * 1000
        return elapsed_ms >= self.max_linger_ms

    @property
    def should_flush(self) -> bool:
        return self.is_full or self.is_expired

    def add(self, message: Message) -> bool:
        """Add a message to the batch. Returns False if batch is full."""
        if self.is_full:
            return False
        self.messages.append(message)
        return True

    def clear(self) -> list[Message]:
        """Drain the batch and return the messages."""
        msgs = self.messages[:]
        self.messages.clear()
        self.created_at = time.time()
        return msgs


class Producer:
    """Publishes messages to topic partitions with configurable acknowledgement.

    The producer uses the partition manager's consistent hash ring to route
    keyed messages to a deterministic partition.  Un-keyed messages are
    distributed via round-robin.
    """

    def __init__(
        self,
        partition_manager: PartitionManager,
        ack_mode: AcknowledgementMode = AcknowledgementMode.LEADER_ACK,
        batch_size: int = 100,
        linger_ms: float = 50.0,
    ) -> None:
        self.partition_manager = partition_manager
        self.ack_mode = ack_mode
        self.batch_size = batch_size
        self.linger_ms = linger_ms
        self._counter: int = 0
        self._batches: dict[str, MessageBatch] = {}
        self._publish_count: int = 0
        self._error_count: int = 0

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def publish(
        self,
        topic_id: str,
        value: bytes,
        key: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> int:
        """Publish a single message and return its offset."""
        message = Message(
            key=key,
            value=value,
            headers=headers or {},
        )
        ring = self.partition_manager.get_hash_ring(topic_id)
        partition_id = ring.get_partition_or_round_robin(key, self._counter)
        self._counter += 1
        partition = self.partition_manager.get_partition(topic_id, partition_id)
        offset = partition.append(message)
        self._publish_count += 1
        return offset

    def publish_batch(
        self,
        topic_id: str,
        messages: list[tuple[bytes, str | None, dict[str, str] | None]],
    ) -> list[int]:
        """Publish a list of (value, key, headers) tuples. Returns offsets."""
        offsets: list[int] = []
        for value, key, headers in messages:
            offset = self.publish(topic_id, value, key=key, headers=headers)
            offsets.append(offset)
        return offsets

    def send_to_batch(
        self,
        topic_id: str,
        value: bytes,
        key: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> list[int] | None:
        """Add a message to the internal batch; auto-flush when ready."""
        if topic_id not in self._batches:
            self._batches[topic_id] = MessageBatch(
                topic_id=topic_id,
                max_size=self.batch_size,
                max_linger_ms=self.linger_ms,
            )
        batch = self._batches[topic_id]
        msg = Message(key=key, value=value, headers=headers or {})
        batch.add(msg)
        if batch.should_flush:
            return self.flush_batch(topic_id)
        return None

    def flush_batch(self, topic_id: str) -> list[int]:
        """Flush all buffered messages for *topic_id* and return their offsets."""
        batch = self._batches.get(topic_id)
        if batch is None:
            return []
        offsets: list[int] = []
        for msg in batch.clear():
            ring = self.partition_manager.get_hash_ring(topic_id)
            pid = ring.get_partition_or_round_robin(msg.key, self._counter)
            self._counter += 1
            partition = self.partition_manager.get_partition(topic_id, pid)
            offset = partition.append(msg)
            offsets.append(offset)
            self._publish_count += 1
        return offsets

    def flush_all(self) -> dict[str, list[int]]:
        """Flush batches for every topic."""
        result: dict[str, list[int]] = {}
        for topic_id in list(self._batches):
            offsets = self.flush_batch(topic_id)
            if offsets:
                result[topic_id] = offsets
        return result

    # ------------------------------------------------------------------
    # Metrics
    # ------------------------------------------------------------------

    @property
    def metrics(self) -> dict[str, Any]:
        return {
            "publish_count": self._publish_count,
            "error_count": self._error_count,
            "pending_batches": {
                tid: len(b.messages) for tid, b in self._batches.items()
            },
        }
