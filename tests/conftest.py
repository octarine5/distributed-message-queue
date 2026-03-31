"""Shared fixtures for the message queue test suite."""

from __future__ import annotations

import pytest

from message_queue.consumer import ConsumerGroup, OffsetTracker
from message_queue.partition import PartitionManager
from message_queue.producer import Producer, AcknowledgementMode
from message_queue.topic import TopicRegistry
from message_queue.broker import Broker


@pytest.fixture
def topic_registry() -> TopicRegistry:
    return TopicRegistry()


@pytest.fixture
def partition_manager() -> PartitionManager:
    return PartitionManager()


@pytest.fixture
def offset_tracker() -> OffsetTracker:
    return OffsetTracker()


@pytest.fixture
def brokers() -> list[str]:
    return ["broker-0", "broker-1", "broker-2"]


@pytest.fixture
def setup_topic(partition_manager: PartitionManager, brokers: list[str]):
    """Create a topic named 'events' with 4 partitions."""
    partition_manager.create_partitions_for_topic(
        topic_id="events",
        partition_count=4,
        replication_factor=2,
        available_brokers=brokers,
    )
    return "events"


@pytest.fixture
def producer(partition_manager: PartitionManager) -> Producer:
    return Producer(partition_manager)


@pytest.fixture
def consumer_group(
    partition_manager: PartitionManager, offset_tracker: OffsetTracker
) -> ConsumerGroup:
    return ConsumerGroup(
        group_id="test-group",
        partition_manager=partition_manager,
        offset_tracker=offset_tracker,
    )


@pytest.fixture
def broker() -> Broker:
    return Broker(broker_id="test-broker")
