"""Tests for partition management and consistent hashing."""

from message_queue.partition import (
    ConsistentHashRing,
    Message,
    Partition,
    PartitionManager,
)


class TestPartition:
    def test_append_and_read(self):
        p = Partition(partition_id=0, topic_id="t")
        msg = Message(key="k1", value=b"hello")
        offset = p.append(msg)
        assert offset == 0
        assert p.high_watermark == 1
        msgs = p.read(0)
        assert len(msgs) == 1
        assert msgs[0].value == b"hello"

    def test_read_respects_max_messages(self):
        p = Partition(partition_id=0, topic_id="t")
        for i in range(10):
            p.append(Message(key=str(i), value=f"v{i}".encode()))
        msgs = p.read(0, max_messages=3)
        assert len(msgs) == 3

    def test_read_beyond_watermark_returns_empty(self):
        p = Partition(partition_id=0, topic_id="t")
        p.append(Message(key="k", value=b"v"))
        assert p.read(10) == []


class TestConsistentHashRing:
    def test_same_key_maps_to_same_partition(self):
        ring = ConsistentHashRing(num_partitions=8)
        pid = ring.get_partition("user-42")
        for _ in range(50):
            assert ring.get_partition("user-42") == pid

    def test_round_robin_when_key_is_none(self):
        ring = ConsistentHashRing(num_partitions=4)
        pids = [ring.get_partition_or_round_robin(None, i) for i in range(8)]
        assert set(pids) == {0, 1, 2, 3}


class TestPartitionManager:
    def test_create_and_get(self, partition_manager, brokers):
        parts = partition_manager.create_partitions_for_topic(
            "t1", partition_count=3, replication_factor=2, available_brokers=brokers
        )
        assert len(parts) == 3
        assert partition_manager.get_partition("t1", 0).topic_id == "t1"

    def test_remove_topic_partitions(self, partition_manager, brokers):
        partition_manager.create_partitions_for_topic(
            "t1", 2, 1, brokers
        )
        partition_manager.remove_topic_partitions("t1")
        import pytest
        with pytest.raises(KeyError):
            partition_manager.get_partition("t1", 0)

    def test_rebalance(self, partition_manager, brokers):
        partition_manager.create_partitions_for_topic("t1", 4, 1, brokers)
        mapping = partition_manager.rebalance(brokers)
        total = sum(len(v) for v in mapping.values())
        assert total == 4
