"""Tests for the producer module."""

from message_queue.partition import Message
from message_queue.producer import (
    AcknowledgementMode,
    MessageBatch,
    Producer,
)


class TestAcknowledgementMode:
    def test_enum_values(self):
        assert AcknowledgementMode.FIRE_AND_FORGET.value == 0
        assert AcknowledgementMode.LEADER_ACK.value == 1
        assert AcknowledgementMode.ALL_REPLICAS_ACK.value == 2


class TestMessageBatch:
    def test_add_and_drain(self):
        batch = MessageBatch(topic_id="t", max_size=3)
        for i in range(3):
            batch.add(Message(key=str(i), value=f"v{i}".encode()))
        assert batch.is_full
        msgs = batch.clear()
        assert len(msgs) == 3
        assert len(batch.messages) == 0


class TestProducer:
    def test_publish_single(self, partition_manager, brokers, setup_topic, producer):
        offset = producer.publish("events", b"hello", key="k1")
        assert isinstance(offset, int)
        assert producer.metrics["publish_count"] == 1

    def test_publish_batch(self, partition_manager, brokers, setup_topic, producer):
        messages = [(f"val{i}".encode(), f"key{i}", None) for i in range(5)]
        offsets = producer.publish_batch("events", messages)
        assert len(offsets) == 5

    def test_keyed_messages_same_partition(self, partition_manager, brokers, setup_topic):
        prod = Producer(partition_manager)
        offsets = [prod.publish("events", b"v", key="same-key") for _ in range(10)]
        # All should go to the same partition, so offsets increment sequentially
        assert offsets == list(range(10))
