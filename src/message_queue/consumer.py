"""Consumer, consumer group, and offset tracking for the message queue."""

from __future__ import annotations

import uuid
from typing import Any

from message_queue.partition import Message, PartitionManager


class OffsetTracker:
    """Tracks committed offsets per (group, topic, partition).

    Consumers commit offsets only *after* successfully processing a message,
    providing at-least-once delivery semantics.
    """

    def __init__(self) -> None:
        self._committed: dict[tuple[str, str, int], int] = {}

    def commit(self, group_id: str, topic_id: str, partition_id: int, offset: int) -> None:
        """Record that *group_id* has processed up to (and including) *offset*."""
        key = (group_id, topic_id, partition_id)
        current = self._committed.get(key, -1)
        if offset > current:
            self._committed[key] = offset

    def get_committed_offset(self, group_id: str, topic_id: str, partition_id: int) -> int:
        """Return the last committed offset, or -1 if none."""
        return self._committed.get((group_id, topic_id, partition_id), -1)

    def reset(self, group_id: str, topic_id: str, partition_id: int) -> None:
        self._committed.pop((group_id, topic_id, partition_id), None)

    def all_offsets(self) -> dict[tuple[str, str, int], int]:
        return dict(self._committed)


class Consumer:
    """Subscribes to topics and polls for new messages.

    Implements at-least-once delivery: the consumer reads messages, processes
    them, and only then commits the offset.  If the consumer crashes before
    committing, the same messages will be re-delivered on the next poll.
    """

    def __init__(
        self,
        consumer_id: str,
        group_id: str,
        partition_manager: PartitionManager,
        offset_tracker: OffsetTracker,
    ) -> None:
        self.consumer_id = consumer_id
        self.group_id = group_id
        self.partition_manager = partition_manager
        self.offset_tracker = offset_tracker
        self._subscriptions: set[str] = set()
        self._assigned_partitions: dict[str, list[int]] = {}

    def subscribe(self, topic_id: str) -> None:
        """Subscribe to a topic."""
        self._subscriptions.add(topic_id)

    def unsubscribe(self, topic_id: str) -> None:
        self._subscriptions.discard(topic_id)
        self._assigned_partitions.pop(topic_id, None)

    def assign_partitions(self, topic_id: str, partition_ids: list[int]) -> None:
        """Manually assign specific partitions for a topic."""
        self._assigned_partitions[topic_id] = partition_ids

    def poll(self, topic_id: str, max_messages: int = 10) -> list[Message]:
        """Poll for new (uncommitted) messages from assigned partitions."""
        if topic_id not in self._subscriptions:
            return []
        partition_ids = self._assigned_partitions.get(topic_id)
        if partition_ids is None:
            try:
                partitions = self.partition_manager.get_partitions_for_topic(topic_id)
                partition_ids = [p.partition_id for p in partitions]
            except KeyError:
                return []

        messages: list[Message] = []
        remaining = max_messages
        for pid in partition_ids:
            if remaining <= 0:
                break
            committed = self.offset_tracker.get_committed_offset(
                self.group_id, topic_id, pid
            )
            start_offset = committed + 1
            partition = self.partition_manager.get_partition(topic_id, pid)
            batch = partition.read(start_offset, max_messages=remaining)
            messages.extend(batch)
            remaining -= len(batch)
        return messages

    def commit(self, topic_id: str, partition_id: int, offset: int) -> None:
        """Commit an offset after successful processing (at-least-once)."""
        self.offset_tracker.commit(self.group_id, topic_id, partition_id, offset)

    def commit_messages(self, topic_id: str, messages: list[Message]) -> None:
        """Convenience: commit the highest offset per partition for a batch."""
        per_partition: dict[int, int] = {}
        for msg in messages:
            pid = self._resolve_partition(topic_id, msg)
            if pid not in per_partition or msg.offset > per_partition[pid]:
                per_partition[pid] = msg.offset
        for pid, offset in per_partition.items():
            self.commit(topic_id, pid, offset)

    def _resolve_partition(self, topic_id: str, message: Message) -> int:
        """Best-effort resolution of a message's partition id."""
        partition_ids = self._assigned_partitions.get(topic_id)
        if partition_ids is None:
            try:
                partitions = self.partition_manager.get_partitions_for_topic(topic_id)
                partition_ids = [p.partition_id for p in partitions]
            except KeyError:
                return 0
        for pid in partition_ids:
            partition = self.partition_manager.get_partition(topic_id, pid)
            msgs = partition.read(message.offset, max_messages=1)
            if msgs and msgs[0].message_id == message.message_id:
                return pid
        return partition_ids[0] if partition_ids else 0

    @property
    def subscriptions(self) -> set[str]:
        return set(self._subscriptions)


class ConsumerGroup:
    """Coordinates multiple consumers for parallel topic consumption.

    Partitions are distributed evenly across group members.  When members
    join or leave, a rebalance assigns partitions so that each partition
    is consumed by exactly one member.
    """

    def __init__(
        self,
        group_id: str,
        partition_manager: PartitionManager,
        offset_tracker: OffsetTracker,
    ) -> None:
        self.group_id = group_id
        self.partition_manager = partition_manager
        self.offset_tracker = offset_tracker
        self._members: dict[str, Consumer] = {}
        self._subscriptions: set[str] = set()

    def add_member(self, consumer_id: str | None = None) -> Consumer:
        """Create and register a new consumer in this group."""
        cid = consumer_id or str(uuid.uuid4())
        consumer = Consumer(
            consumer_id=cid,
            group_id=self.group_id,
            partition_manager=self.partition_manager,
            offset_tracker=self.offset_tracker,
        )
        for topic_id in self._subscriptions:
            consumer.subscribe(topic_id)
        self._members[cid] = consumer
        self._rebalance()
        return consumer

    def remove_member(self, consumer_id: str) -> None:
        self._members.pop(consumer_id, None)
        self._rebalance()

    def subscribe(self, topic_id: str) -> None:
        """Subscribe the entire group to a topic and rebalance."""
        self._subscriptions.add(topic_id)
        for consumer in self._members.values():
            consumer.subscribe(topic_id)
        self._rebalance()

    def _rebalance(self) -> None:
        """Distribute partitions evenly across current members."""
        members = list(self._members.values())
        if not members:
            return
        for topic_id in self._subscriptions:
            try:
                partitions = self.partition_manager.get_partitions_for_topic(topic_id)
            except KeyError:
                continue
            pids = [p.partition_id for p in partitions]
            for consumer in members:
                consumer.assign_partitions(topic_id, [])
            for idx, pid in enumerate(pids):
                consumer = members[idx % len(members)]
                current = consumer._assigned_partitions.get(topic_id, [])
                consumer.assign_partitions(topic_id, current + [pid])

    @property
    def members(self) -> list[Consumer]:
        return list(self._members.values())

    @property
    def member_count(self) -> int:
        return len(self._members)

    def to_dict(self) -> dict[str, Any]:
        return {
            "group_id": self.group_id,
            "member_count": self.member_count,
            "subscriptions": list(self._subscriptions),
            "members": [c.consumer_id for c in self._members.values()],
        }
