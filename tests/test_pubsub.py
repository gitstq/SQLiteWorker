"""
Tests for the pub/sub messaging system.
"""

import os
import tempfile
import time
import pytest

from sqliteworker.core.pubsub import PubSub
from sqliteworker.exceptions import (
    ConsumerNotFoundError,
    TopicNotFoundError,
)


@pytest.fixture
def db_path():
    """Create a temporary database file for testing."""
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    yield path
    if os.path.exists(path):
        os.unlink(path)


@pytest.fixture
def pubsub(db_path):
    """Create a PubSub instance with initialized schema."""
    ps = PubSub(db_path)
    ps.init_schema()
    return ps


class TestTopicManagement:
    """Tests for topic CRUD operations."""

    def test_create_topic(self, pubsub):
        pubsub.create_topic("events")
        topics = pubsub.list_topics()
        assert "events" in topics

    def test_create_topic_idempotent(self, pubsub):
        pubsub.create_topic("events")
        pubsub.create_topic("events")  # Should not raise
        topics = pubsub.list_topics()
        assert len(topics) == 1

    def test_delete_topic(self, pubsub):
        pubsub.create_topic("events")
        pubsub.delete_topic("events")
        topics = pubsub.list_topics()
        assert "events" not in topics

    def test_delete_nonexistent_topic(self, pubsub):
        with pytest.raises(TopicNotFoundError):
            pubsub.delete_topic("nonexistent")

    def test_list_topics(self, pubsub):
        pubsub.create_topic("topic_a")
        pubsub.create_topic("topic_b")
        topics = pubsub.list_topics()
        assert len(topics) == 2

    def test_ensure_topic(self, pubsub):
        pubsub.ensure_topic("auto_topic")
        topics = pubsub.list_topics()
        assert "auto_topic" in topics


class TestPublishing:
    """Tests for message publishing."""

    def test_publish_basic(self, pubsub):
        msg_id = pubsub.publish("events", {"type": "user_created", "id": 1})
        assert msg_id is not None
        assert msg_id > 0

    def test_publish_creates_topic(self, pubsub):
        pubsub.publish("new_topic", {"data": "test"})
        topics = pubsub.list_topics()
        assert "new_topic" in topics

    def test_publish_with_ttl(self, pubsub):
        msg_id = pubsub.publish("events", {"data": "ephemeral"}, ttl=1.0)
        assert msg_id is not None

    def test_get_message_count(self, pubsub):
        pubsub.publish("events", {"data": "msg1"})
        pubsub.publish("events", {"data": "msg2"})
        count = pubsub.get_message_count("events")
        assert count == 2


class TestConsuming:
    """Tests for message consumption."""

    def test_subscribe_and_consume(self, pubsub):
        consumer = pubsub.subscribe("events", "consumer1")
        assert consumer.consumer_name == "consumer1"
        assert consumer.topic == "events"

    def test_consume_messages(self, pubsub):
        pubsub.subscribe("events", "consumer1")
        pubsub.publish("events", {"data": "msg1"})
        pubsub.publish("events", {"data": "msg2"})

        messages = pubsub.consume("events", "consumer1", max_messages=10)
        assert len(messages) == 2
        assert messages[0].payload["data"] == "msg1"
        assert messages[1].payload["data"] == "msg2"

    def test_consume_respects_offset(self, pubsub):
        pubsub.subscribe("events", "consumer1")
        pubsub.publish("events", {"data": "msg1"})
        pubsub.publish("events", {"data": "msg2"})

        # Consume first message
        messages = pubsub.consume("events", "consumer1", max_messages=1)
        assert len(messages) == 1

        # Consume remaining
        messages = pubsub.consume("events", "consumer1", max_messages=10)
        assert len(messages) == 1
        assert messages[0].payload["data"] == "msg2"

    def test_consume_no_new_messages(self, pubsub):
        pubsub.subscribe("events", "consumer1")
        messages = pubsub.consume("events", "consumer1")
        assert len(messages) == 0

    def test_consume_nonexistent_consumer(self, pubsub):
        with pytest.raises(ConsumerNotFoundError):
            pubsub.consume("events", "nonexistent")

    def test_unsubscribe(self, pubsub):
        pubsub.subscribe("events", "consumer1")
        pubsub.unsubscribe("consumer1", "events")
        with pytest.raises(ConsumerNotFoundError):
            pubsub.consume("events", "consumer1")

    def test_unsubscribe_nonexistent(self, pubsub):
        with pytest.raises(ConsumerNotFoundError):
            pubsub.unsubscribe("events", "nonexistent")

    def test_multiple_consumers_independent(self, pubsub):
        pubsub.subscribe("events", "consumer_a")
        pubsub.subscribe("events", "consumer_b")
        pubsub.publish("events", {"data": "msg1"})

        msgs_a = pubsub.consume("events", "consumer_a")
        msgs_b = pubsub.consume("events", "consumer_b")
        assert len(msgs_a) == 1
        assert len(msgs_b) == 1


class TestPeek:
    """Tests for message peeking."""

    def test_peek_messages(self, pubsub):
        pubsub.publish("events", {"data": "msg1"})
        pubsub.publish("events", {"data": "msg2"})

        messages = pubsub.peek("events", max_messages=10)
        assert len(messages) == 2

    def test_peek_with_offset(self, pubsub):
        pubsub.publish("events", {"data": "msg1"})
        pubsub.publish("events", {"data": "msg2"})

        messages = pubsub.peek("events", max_messages=1, offset=0)
        assert len(messages) == 1
        assert messages[0].payload["data"] == "msg1"


class TestConsumerManagement:
    """Tests for consumer listing and info."""

    def test_list_consumers(self, pubsub):
        pubsub.subscribe("events", "consumer1")
        pubsub.subscribe("alerts", "consumer2")
        consumers = pubsub.list_consumers()
        assert len(consumers) == 2

    def test_list_consumers_by_topic(self, pubsub):
        pubsub.subscribe("events", "consumer1")
        pubsub.subscribe("alerts", "consumer2")
        consumers = pubsub.list_consumers(topic="events")
        assert len(consumers) == 1
        assert consumers[0].consumer_name == "consumer1"

    def test_get_consumer_info(self, pubsub):
        pubsub.subscribe("events", "consumer1")
        info = pubsub.get_consumer_info("consumer1", "events")
        assert info is not None
        assert info.consumer_name == "consumer1"


class TestExpiredMessages:
    """Tests for ephemeral message expiration."""

    def test_expired_messages_not_consumed(self, pubsub):
        # Subscribe first, then publish
        pubsub.subscribe("events", "consumer1")
        pubsub.publish("events", {"data": "permanent"})
        pubsub.publish("events", {"data": "ephemeral"}, ttl=0.05)

        time.sleep(0.1)

        messages = pubsub.consume("events", "consumer1", max_messages=10)
        assert len(messages) == 1
        assert messages[0].payload["data"] == "permanent"

    def test_purge_expired(self, pubsub):
        pubsub.publish("events", {"data": "ephemeral"}, ttl=0.001)
        time.sleep(0.01)
        count = pubsub.purge_expired()
        assert count == 1


class TestPurgeTopic:
    """Tests for topic purging."""

    def test_purge_topic(self, pubsub):
        pubsub.publish("events", {"data": "msg1"})
        pubsub.publish("events", {"data": "msg2"})
        count = pubsub.purge_topic("events")
        assert count == 2
        assert pubsub.get_message_count("events") == 0
