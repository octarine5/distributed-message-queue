"""Broker and broker coordinator for the distributed message queue."""

from __future__ import annotations

import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from message_queue.consumer import ConsumerGroup, OffsetTracker
from message_queue.partition import PartitionManager
from message_queue.producer import AcknowledgementMode, Producer
from message_queue.replication import ReplicationManager, LeaderElection
from message_queue.topic import TopicRegistry


@dataclass
class BrokerInfo:
    broker_id: str
    host: str
    port: int
    joined_at: float = field(default_factory=time.time)
    is_alive: bool = True


class Broker:
    """A single message-queue broker node.

    Holds references to the topic registry, partition manager, producer,
    consumer groups, offset tracker, and replication layer.
    """

    def __init__(
        self,
        broker_id: str | None = None,
        host: str = "localhost",
        port: int = 9092,
    ) -> None:
        self.broker_id = broker_id or str(uuid.uuid4())
        self.host = host
        self.port = port

        self.topic_registry = TopicRegistry()
        self.partition_manager = PartitionManager()
        self.offset_tracker = OffsetTracker()
        self.replication_manager = ReplicationManager(self.partition_manager)
        self.leader_election = LeaderElection(self.replication_manager)
        self.producer = Producer(self.partition_manager)

        self._consumer_groups: dict[str, ConsumerGroup] = {}
        self._available_brokers: list[str] = [self.broker_id]

    # ------------------------------------------------------------------
    # Topic operations
    # ------------------------------------------------------------------

    def create_topic(
        self,
        topic_id: str,
        partition_count: int = 6,
        replication_factor: int = 3,
    ) -> dict[str, Any]:
        topic = self.topic_registry.create_topic(
            topic_id=topic_id,
            partition_count=partition_count,
            replication_factor=min(replication_factor, len(self._available_brokers)),
        )
        partitions = self.partition_manager.create_partitions_for_topic(
            topic_id=topic_id,
            partition_count=partition_count,
            replication_factor=min(replication_factor, len(self._available_brokers)),
            available_brokers=self._available_brokers,
        )
        # Register replicas
        for p in partitions:
            self.replication_manager.register_replicas(
                topic_id, p.partition_id, p.replicas, p.leader or self.broker_id
            )
        return topic.to_dict()

    def delete_topic(self, topic_id: str) -> dict[str, Any]:
        topic = self.topic_registry.delete_topic(topic_id)
        self.partition_manager.remove_topic_partitions(topic_id)
        return topic.to_dict()

    def list_topics(self) -> list[dict[str, Any]]:
        return [t.to_dict() for t in self.topic_registry.list_topics()]

    # ------------------------------------------------------------------
    # Publish / consume
    # ------------------------------------------------------------------

    def publish(
        self, topic_id: str, value: bytes, key: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> int:
        return self.producer.publish(topic_id, value, key=key, headers=headers)

    def subscribe(self, topic_id: str, group_id: str, consumer_id: str | None = None) -> dict[str, Any]:
        group = self._get_or_create_group(group_id)
        group.subscribe(topic_id)
        consumer = group.add_member(consumer_id)
        return {"group_id": group_id, "consumer_id": consumer.consumer_id}

    def poll(self, topic_id: str, group_id: str, max_messages: int = 10) -> list[dict[str, Any]]:
        group = self._consumer_groups.get(group_id)
        if group is None:
            return []
        messages: list[dict[str, Any]] = []
        for consumer in group.members:
            msgs = consumer.poll(topic_id, max_messages=max_messages - len(messages))
            messages.extend(m.to_dict() for m in msgs)
            if len(messages) >= max_messages:
                break
        return messages

    def commit(self, topic_id: str, group_id: str, partition_id: int, offset: int) -> None:
        self.offset_tracker.commit(group_id, topic_id, partition_id, offset)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------

    def _get_or_create_group(self, group_id: str) -> ConsumerGroup:
        if group_id not in self._consumer_groups:
            self._consumer_groups[group_id] = ConsumerGroup(
                group_id=group_id,
                partition_manager=self.partition_manager,
                offset_tracker=self.offset_tracker,
            )
        return self._consumer_groups[group_id]

    @property
    def metrics(self) -> dict[str, Any]:
        return {
            "broker_id": self.broker_id,
            "topics": self.topic_registry.count,
            "consumer_groups": len(self._consumer_groups),
            "producer": self.producer.metrics,
        }


class BrokerCoordinator:
    """Coordinates multiple brokers in a cluster.

    Tracks broker liveness and orchestrates partition rebalancing when
    brokers join or leave.
    """

    def __init__(self) -> None:
        self._brokers: dict[str, BrokerInfo] = {}
        self._leader_id: str | None = None

    def register_broker(self, broker_id: str, host: str = "localhost", port: int = 9092) -> BrokerInfo:
        info = BrokerInfo(broker_id=broker_id, host=host, port=port)
        self._brokers[broker_id] = info
        if self._leader_id is None:
            self._leader_id = broker_id
        return info

    def deregister_broker(self, broker_id: str) -> None:
        info = self._brokers.get(broker_id)
        if info:
            info.is_alive = False
        if self._leader_id == broker_id:
            alive = [b for b in self._brokers.values() if b.is_alive]
            self._leader_id = alive[0].broker_id if alive else None

    def get_alive_brokers(self) -> list[str]:
        return [b.broker_id for b in self._brokers.values() if b.is_alive]

    @property
    def leader(self) -> str | None:
        return self._leader_id

    @property
    def broker_count(self) -> int:
        return sum(1 for b in self._brokers.values() if b.is_alive)

    def to_dict(self) -> dict[str, Any]:
        return {
            "leader": self._leader_id,
            "brokers": [
                {"broker_id": b.broker_id, "host": b.host, "port": b.port, "is_alive": b.is_alive}
                for b in self._brokers.values()
            ],
        }
