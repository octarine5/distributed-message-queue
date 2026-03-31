"""Partition management with consistent hashing for message distribution."""

from __future__ import annotations

import hashlib
import time
import uuid
from dataclasses import dataclass, field
from typing import Any


@dataclass
class Message:
    """A single message in a partition log."""

    key: str | None
    value: bytes
    headers: dict[str, str] = field(default_factory=dict)
    timestamp: float = field(default_factory=time.time)
    offset: int = -1
    message_id: str = field(default_factory=lambda: str(uuid.uuid4()))

    def to_dict(self) -> dict[str, Any]:
        return {
            "message_id": self.message_id,
            "key": self.key,
            "value": self.value.decode("utf-8", errors="replace"),
            "headers": self.headers,
            "timestamp": self.timestamp,
            "offset": self.offset,
        }


class Partition:
    """An append-only log partition belonging to a topic."""

    def __init__(
        self,
        partition_id: int,
        topic_id: str,
        replicas: list[str] | None = None,
        leader: str | None = None,
    ) -> None:
        self.partition_id = partition_id
        self.topic_id = topic_id
        self.replicas: list[str] = replicas or []
        self.leader: str | None = leader
        self._messages: list[Message] = []
        self._next_offset: int = 0

    def append(self, message: Message) -> int:
        """Append a message to the partition log and return its offset."""
        message.offset = self._next_offset
        self._messages.append(message)
        self._next_offset += 1
        return message.offset

    def read(self, offset: int, max_messages: int = 100) -> list[Message]:
        """Read messages starting from the given offset."""
        if offset < 0:
            offset = 0
        if offset >= self._next_offset:
            return []
        end = min(offset + max_messages, self._next_offset)
        return self._messages[offset:end]

    @property
    def high_watermark(self) -> int:
        """The offset of the next message to be written."""
        return self._next_offset

    @property
    def log_size(self) -> int:
        return len(self._messages)

    def to_dict(self) -> dict[str, Any]:
        return {
            "partition_id": self.partition_id,
            "topic_id": self.topic_id,
            "high_watermark": self.high_watermark,
            "log_size": self.log_size,
            "replicas": self.replicas,
            "leader": self.leader,
        }


class ConsistentHashRing:
    """Consistent hash ring for distributing messages across partitions.

    Uses virtual nodes to ensure even distribution. When a message key is
    hashed, it is placed on the ring and routed to the nearest partition
    in clockwise order.
    """

    def __init__(self, num_partitions: int, virtual_nodes: int = 128) -> None:
        self.num_partitions = num_partitions
        self.virtual_nodes = virtual_nodes
        self._ring: list[tuple[int, int]] = []  # (hash_value, partition_id)
        self._build_ring()

    def _build_ring(self) -> None:
        self._ring.clear()
        for partition_id in range(self.num_partitions):
            for vn in range(self.virtual_nodes):
                key = f"partition-{partition_id}-vn-{vn}"
                h = self._hash(key)
                self._ring.append((h, partition_id))
        self._ring.sort(key=lambda x: x[0])

    @staticmethod
    def _hash(key: str) -> int:
        return int(hashlib.md5(key.encode()).hexdigest(), 16)

    def get_partition(self, message_key: str) -> int:
        """Return the partition ID for a given message key."""
        if not self._ring:
            return 0
        h = self._hash(message_key)
        # Binary search for the first node >= h
        lo, hi = 0, len(self._ring) - 1
        while lo < hi:
            mid = (lo + hi) // 2
            if self._ring[mid][0] < h:
                lo = mid + 1
            else:
                hi = mid
        if self._ring[lo][0] >= h:
            return self._ring[lo][1]
        # Wrap around to the first node
        return self._ring[0][1]

    def get_partition_or_round_robin(self, message_key: str | None, counter: int) -> int:
        """Get partition by key hash, or round-robin if key is None."""
        if message_key is not None:
            return self.get_partition(message_key)
        return counter % self.num_partitions


class PartitionManager:
    """Manages partitions across brokers including assignment and rebalancing."""

    def __init__(self) -> None:
        self._partitions: dict[str, dict[int, Partition]] = {}
        self._broker_assignments: dict[str, list[tuple[str, int]]] = {}
        self._hash_rings: dict[str, ConsistentHashRing] = {}

    def create_partitions_for_topic(
        self,
        topic_id: str,
        partition_count: int,
        replication_factor: int,
        available_brokers: list[str],
    ) -> list[Partition]:
        """Create partitions for a topic and assign them to brokers."""
        if topic_id in self._partitions:
            raise ValueError(f"Partitions already exist for topic '{topic_id}'")

        partitions: dict[int, Partition] = {}
        for i in range(partition_count):
            # Assign replicas using round-robin across brokers
            replicas = []
            for r in range(min(replication_factor, len(available_brokers))):
                broker_idx = (i + r) % len(available_brokers)
                replicas.append(available_brokers[broker_idx])

            leader = replicas[0] if replicas else None
            partition = Partition(
                partition_id=i,
                topic_id=topic_id,
                replicas=replicas,
                leader=leader,
            )
            partitions[i] = partition

            # Track broker assignments
            for broker_id in replicas:
                if broker_id not in self._broker_assignments:
                    self._broker_assignments[broker_id] = []
                self._broker_assignments[broker_id].append((topic_id, i))

        self._partitions[topic_id] = partitions
        self._hash_rings[topic_id] = ConsistentHashRing(partition_count)
        return list(partitions.values())

    def get_partition(self, topic_id: str, partition_id: int) -> Partition:
        if topic_id not in self._partitions:
            raise KeyError(f"No partitions for topic '{topic_id}'")
        if partition_id not in self._partitions[topic_id]:
            raise KeyError(f"Partition {partition_id} not found for topic '{topic_id}'")
        return self._partitions[topic_id][partition_id]

    def get_partitions_for_topic(self, topic_id: str) -> list[Partition]:
        if topic_id not in self._partitions:
            raise KeyError(f"No partitions for topic '{topic_id}'")
        return list(self._partitions[topic_id].values())

    def get_hash_ring(self, topic_id: str) -> ConsistentHashRing:
        if topic_id not in self._hash_rings:
            raise KeyError(f"No hash ring for topic '{topic_id}'")
        return self._hash_rings[topic_id]

    def remove_topic_partitions(self, topic_id: str) -> None:
        self._partitions.pop(topic_id, None)
        self._hash_rings.pop(topic_id, None)
        # Clean up broker assignments
        for broker_id in self._broker_assignments:
            self._broker_assignments[broker_id] = [
                (t, p) for t, p in self._broker_assignments[broker_id] if t != topic_id
            ]

    def rebalance(self, available_brokers: list[str]) -> dict[str, list[tuple[str, int]]]:
        """Rebalance partition assignments across the available brokers.

        Returns the new broker-to-partition mapping.
        """
        new_assignments: dict[str, list[tuple[str, int]]] = {b: [] for b in available_brokers}
        all_partitions: list[tuple[str, int]] = []

        for topic_id, parts in self._partitions.items():
            for partition_id, partition in parts.items():
                all_partitions.append((topic_id, partition_id))

        # Simple round-robin rebalance
        for idx, (topic_id, partition_id) in enumerate(all_partitions):
            broker_id = available_brokers[idx % len(available_brokers)]
            new_assignments[broker_id].append((topic_id, partition_id))
            partition = self._partitions[topic_id][partition_id]
            partition.leader = broker_id
            if broker_id not in partition.replicas:
                partition.replicas = [broker_id] + partition.replicas[1:]

        self._broker_assignments = new_assignments
        return new_assignments

    def get_broker_partitions(self, broker_id: str) -> list[tuple[str, int]]:
        return self._broker_assignments.get(broker_id, [])
