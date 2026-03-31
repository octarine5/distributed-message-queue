"""Replication management and leader election for partition high-availability."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from message_queue.partition import Message, Partition, PartitionManager


class ReplicaRole(Enum):
    LEADER = "leader"
    FOLLOWER = "follower"


@dataclass
class ReplicaState:
    """Tracks the replication state of a single replica."""

    broker_id: str
    role: ReplicaRole
    last_synced_offset: int = -1
    is_in_sync: bool = True
    last_heartbeat: float = field(default_factory=time.monotonic)


class ReplicationManager:
    """Manages partition replication across brokers.

    The leader accepts writes and the followers replicate the log.  A replica
    is considered *in-sync* (ISR) if it is within *max_lag* messages of the
    leader's high-watermark and has sent a heartbeat within *heartbeat_timeout*.
    """

    def __init__(
        self,
        partition_manager: PartitionManager,
        max_lag: int = 100,
        heartbeat_timeout: float = 10.0,
    ) -> None:
        self.partition_manager = partition_manager
        self.max_lag = max_lag
        self.heartbeat_timeout = heartbeat_timeout
        # (topic_id, partition_id) -> {broker_id: ReplicaState}
        self._replicas: dict[tuple[str, int], dict[str, ReplicaState]] = {}

    def register_replicas(
        self, topic_id: str, partition_id: int, broker_ids: list[str], leader: str
    ) -> None:
        """Register replica set for a partition."""
        key = (topic_id, partition_id)
        self._replicas[key] = {}
        for bid in broker_ids:
            role = ReplicaRole.LEADER if bid == leader else ReplicaRole.FOLLOWER
            self._replicas[key][bid] = ReplicaState(broker_id=bid, role=role)

    def replicate(self, topic_id: str, partition_id: int, message: Message) -> int:
        """Replicate a message to follower partitions (simulated).

        Returns the number of followers that acknowledged.
        """
        key = (topic_id, partition_id)
        replicas = self._replicas.get(key, {})
        ack_count = 0
        for bid, state in replicas.items():
            if state.role == ReplicaRole.FOLLOWER:
                state.last_synced_offset = message.offset
                state.last_heartbeat = time.monotonic()
                ack_count += 1
        return ack_count

    def get_in_sync_replicas(self, topic_id: str, partition_id: int) -> list[str]:
        key = (topic_id, partition_id)
        replicas = self._replicas.get(key, {})
        leader_hw = self._leader_high_watermark(topic_id, partition_id)
        now = time.monotonic()
        isr: list[str] = []
        for bid, state in replicas.items():
            lag = leader_hw - state.last_synced_offset - 1
            heartbeat_ok = (now - state.last_heartbeat) < self.heartbeat_timeout
            if state.role == ReplicaRole.LEADER or (lag <= self.max_lag and heartbeat_ok):
                state.is_in_sync = True
                isr.append(bid)
            else:
                state.is_in_sync = False
        return isr

    def _leader_high_watermark(self, topic_id: str, partition_id: int) -> int:
        try:
            partition = self.partition_manager.get_partition(topic_id, partition_id)
            return partition.high_watermark
        except KeyError:
            return 0

    def heartbeat(self, topic_id: str, partition_id: int, broker_id: str) -> None:
        key = (topic_id, partition_id)
        replicas = self._replicas.get(key, {})
        if broker_id in replicas:
            replicas[broker_id].last_heartbeat = time.monotonic()


class LeaderElection:
    """Elects a new leader from the in-sync replica set when the current leader fails."""

    def __init__(self, replication_manager: ReplicationManager) -> None:
        self.replication_manager = replication_manager
        self._election_history: list[dict[str, Any]] = []

    def elect(self, topic_id: str, partition_id: int) -> str | None:
        """Elect a new leader from the ISR. Returns the new leader broker_id or None."""
        isr = self.replication_manager.get_in_sync_replicas(topic_id, partition_id)
        key = (topic_id, partition_id)
        replicas = self.replication_manager._replicas.get(key, {})

        # Pick the first ISR member that is not the current leader
        current_leader = None
        for bid, state in replicas.items():
            if state.role == ReplicaRole.LEADER:
                current_leader = bid
                break

        candidates = [bid for bid in isr if bid != current_leader]
        if not candidates:
            return current_leader  # keep existing

        new_leader = candidates[0]

        # Update roles
        if current_leader and current_leader in replicas:
            replicas[current_leader].role = ReplicaRole.FOLLOWER
        replicas[new_leader].role = ReplicaRole.LEADER

        self._election_history.append({
            "topic_id": topic_id,
            "partition_id": partition_id,
            "old_leader": current_leader,
            "new_leader": new_leader,
            "timestamp": time.time(),
        })
        return new_leader

    @property
    def history(self) -> list[dict[str, Any]]:
        return list(self._election_history)
