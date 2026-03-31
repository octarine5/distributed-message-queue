"""Tests for consumer, consumer group, and offset tracking."""

from message_queue.consumer import Consumer, ConsumerGroup, OffsetTracker
from message_queue.partition import Message


class TestOffsetTracker:
    def test_commit_and_get(self):
        tracker = OffsetTracker()
        tracker.commit("g1", "t1", 0, 5)
        assert tracker.get_committed_offset("g1", "t1", 0) == 5

    def test_only_advances(self):
        tracker = OffsetTracker()
        tracker.commit("g1", "t1", 0, 10)
        tracker.commit("g1", "t1", 0, 3)
        assert tracker.get_committed_offset("g1", "t1", 0) == 10

    def test_default_minus_one(self):
        tracker = OffsetTracker()
        assert tracker.get_committed_offset("g1", "t1", 0) == -1


class TestConsumer:
    def test_poll_returns_messages(
        self, partition_manager, offset_tracker, brokers, setup_topic, producer
    ):
        producer.publish("events", b"msg1", key="k1")
        producer.publish("events", b"msg2", key="k1")

        consumer = Consumer(
            consumer_id="c1",
            group_id="g1",
            partition_manager=partition_manager,
            offset_tracker=offset_tracker,
        )
        consumer.subscribe("events")
        msgs = consumer.poll("events", max_messages=10)
        assert len(msgs) >= 2

    def test_at_least_once_redelivery(
        self, partition_manager, offset_tracker, brokers, setup_topic, producer
    ):
        """Messages are re-delivered if the offset is not committed."""
        producer.publish("events", b"important", key="k1")

        consumer = Consumer(
            consumer_id="c1",
            group_id="g1",
            partition_manager=partition_manager,
            offset_tracker=offset_tracker,
        )
        consumer.subscribe("events")

        first = consumer.poll("events")
        assert len(first) >= 1

        # Do NOT commit — poll again should redeliver
        second = consumer.poll("events")
        assert len(second) >= 1


class TestConsumerGroup:
    def test_rebalance_assigns_all_partitions(
        self, partition_manager, offset_tracker, brokers, setup_topic, consumer_group
    ):
        consumer_group.subscribe("events")
        c1 = consumer_group.add_member("c1")
        c2 = consumer_group.add_member("c2")

        all_assigned: set[int] = set()
        for member in consumer_group.members:
            all_assigned.update(member._assigned_partitions.get("events", []))

        # All 4 partitions should be assigned
        assert all_assigned == {0, 1, 2, 3}

    def test_remove_member_triggers_rebalance(
        self, partition_manager, offset_tracker, brokers, setup_topic, consumer_group
    ):
        consumer_group.subscribe("events")
        consumer_group.add_member("c1")
        consumer_group.add_member("c2")
        consumer_group.remove_member("c2")

        # Remaining member should own all partitions
        remaining = consumer_group.members[0]
        assert set(remaining._assigned_partitions.get("events", [])) == {0, 1, 2, 3}
