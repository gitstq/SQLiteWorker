"""
Pub/Sub messaging system for SQLiteWorker.

Provides both ephemeral and durable message streams with per-consumer
offsets. Ephemeral messages expire after a configurable TTL and are
automatically cleaned up. Durable consumers track their read position
and can resume from where they left off after a restart.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from typing import Any, Dict, List, Optional

from ..exceptions import (
    ConsumerNotFoundError,
    PubSubError,
    SubscriptionError,
    TopicNotFoundError,
)
from .models import Consumer, PubSubMessage

logger = logging.getLogger(__name__)

_CREATE_TOPICS_TABLE = """
CREATE TABLE IF NOT EXISTS sw_pubsub_topics (
    name TEXT PRIMARY KEY,
    created_at REAL NOT NULL
);
"""

_CREATE_MESSAGES_TABLE = """
CREATE TABLE IF NOT EXISTS sw_pubsub_messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL,
    expires_at REAL,
    FOREIGN KEY (topic) REFERENCES sw_pubsub_topics(name) ON DELETE CASCADE
);
"""

_CREATE_CONSUMERS_TABLE = """
CREATE TABLE IF NOT EXISTS sw_pubsub_consumers (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    consumer_name TEXT NOT NULL,
    topic TEXT NOT NULL,
    offset INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    UNIQUE(consumer_name, topic),
    FOREIGN KEY (topic) REFERENCES sw_pubsub_topics(name) ON DELETE CASCADE
);
"""

_CREATE_PUBSUB_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_pubsub_msgs_topic_id ON sw_pubsub_messages(topic, id);",
    "CREATE INDEX IF NOT EXISTS idx_pubsub_msgs_expires ON sw_pubsub_messages(expires_at);",
]


class PubSub:
    """Pub/Sub messaging system backed by SQLite.

    Supports both ephemeral messages (with TTL) and durable consumers
    that track their read offset. Messages are stored in SQLite tables
    and can be consumed by multiple consumers independently.

    Attributes:
        db_path: Path to the SQLite database file.
    """

    def __init__(self, db_path: str):
        """Initialize the PubSub system.

        Args:
            db_path: Path to the SQLite database file.
        """
        self.db_path = db_path

    def _get_connection(self) -> sqlite3.Connection:
        """Create a new SQLite connection with WAL mode enabled.

        Returns:
            A configured sqlite3.Connection instance.
        """
        conn = sqlite3.connect(self.db_path, timeout=30.0)
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    def init_schema(self) -> None:
        """Initialize the pub/sub schema in the database."""
        conn = self._get_connection()
        try:
            conn.execute(_CREATE_TOPICS_TABLE)
            conn.execute(_CREATE_MESSAGES_TABLE)
            conn.execute(_CREATE_CONSUMERS_TABLE)
            for index_sql in _CREATE_PUBSUB_INDEXES:
                conn.execute(index_sql)
            conn.commit()
            logger.info("PubSub schema initialized")
        finally:
            conn.close()

    # --- Topic Management ---

    def create_topic(self, name: str) -> None:
        """Create a new pub/sub topic.

        Args:
            name: Unique name for the topic.

        Raises:
            PubSubError: If the topic already exists or a database error occurs.
        """
        conn = self._get_connection()
        try:
            conn.execute(
                "INSERT INTO sw_pubsub_topics (name, created_at) VALUES (?, ?)",
                (name, time.time()),
            )
            conn.commit()
            logger.info("Created pubsub topic: %s", name)
        except sqlite3.IntegrityError:
            logger.debug("Topic '%s' already exists", name)
        except sqlite3.Error as e:
            raise PubSubError(f"Failed to create topic '{name}': {e}") from e
        finally:
            conn.close()

    def delete_topic(self, name: str) -> None:
        """Delete a topic and all its messages and consumers.

        Args:
            name: Name of the topic to delete.

        Raises:
            TopicNotFoundError: If the topic does not exist.
        """
        conn = self._get_connection()
        try:
            cursor = conn.execute(
                "DELETE FROM sw_pubsub_topics WHERE name = ?", (name,)
            )
            if cursor.rowcount == 0:
                raise TopicNotFoundError(f"Topic '{name}' not found")
            conn.commit()
            logger.info("Deleted pubsub topic: %s", name)
        except TopicNotFoundError:
            raise
        except sqlite3.Error as e:
            raise PubSubError(f"Failed to delete topic '{name}': {e}") from e
        finally:
            conn.close()

    def list_topics(self) -> List[str]:
        """List all pub/sub topics.

        Returns:
            A list of topic names.
        """
        conn = self._get_connection()
        try:
            rows = conn.execute(
                "SELECT name FROM sw_pubsub_topics ORDER BY name"
            ).fetchall()
            return [row[0] for row in rows]
        except sqlite3.Error as e:
            raise PubSubError(f"Failed to list topics: {e}") from e
        finally:
            conn.close()

    def ensure_topic(self, name: str) -> None:
        """Ensure a topic exists, creating it if necessary.

        Args:
            name: Name of the topic.
        """
        self.create_topic(name)

    # --- Publishing ---

    def publish(
        self,
        topic: str,
        payload: Dict[str, Any],
        ttl: Optional[float] = None,
    ) -> int:
        """Publish a message to a topic.

        Args:
            topic: Name of the topic to publish to.
            payload: JSON-serializable message payload.
            ttl: Optional time-to-live in seconds for ephemeral messages.

        Returns:
            The message ID.

        Raises:
            PubSubError: If a database error occurs.
        """
        self.ensure_topic(topic)

        now = time.time()
        expires_at = now + ttl if ttl is not None and ttl > 0 else None
        payload_json = json.dumps(payload, default=str)

        conn = self._get_connection()
        try:
            cursor = conn.execute(
                "INSERT INTO sw_pubsub_messages (topic, payload, created_at, expires_at) "
                "VALUES (?, ?, ?, ?)",
                (topic, payload_json, now, expires_at),
            )
            msg_id = cursor.lastrowid
            conn.commit()
            logger.debug(
                "Published message %d to topic '%s' (ttl=%s)",
                msg_id,
                topic,
                ttl,
            )
            return msg_id
        except sqlite3.Error as e:
            raise PubSubError(f"Failed to publish to topic '{topic}': {e}") from e
        finally:
            conn.close()

    # --- Consuming ---

    def subscribe(self, topic: str, consumer_name: str) -> Consumer:
        """Subscribe a consumer to a topic.

        Creates or returns an existing consumer subscription. The consumer
        will track its read offset for durable consumption.

        Args:
            topic: Name of the topic to subscribe to.
            consumer_name: Unique name for the consumer.

        Returns:
            The Consumer object.

        Raises:
            SubscriptionError: If a database error occurs.
        """
        self.ensure_topic(topic)

        conn = self._get_connection()
        try:
            # Check if consumer already exists
            row = conn.execute(
                "SELECT id, consumer_name, topic, offset, created_at "
                "FROM sw_pubsub_consumers WHERE consumer_name = ? AND topic = ?",
                (consumer_name, topic),
            ).fetchone()

            if row:
                consumer = Consumer.from_row(row)
                logger.debug(
                    "Consumer '%s' already subscribed to '%s' (offset=%d)",
                    consumer_name,
                    topic,
                    consumer.offset,
                )
                return consumer

            now = time.time()
            # Get the current max message ID as starting offset
            max_id_row = conn.execute(
                "SELECT MAX(id) FROM sw_pubsub_messages WHERE topic = ?",
                (topic,),
            ).fetchone()
            start_offset = max_id_row[0] if max_id_row and max_id_row[0] else 0

            cursor = conn.execute(
                "INSERT INTO sw_pubsub_consumers (consumer_name, topic, offset, created_at) "
                "VALUES (?, ?, ?, ?)",
                (consumer_name, topic, start_offset, now),
            )
            consumer_id = cursor.lastrowid
            conn.commit()

            consumer = Consumer(
                id=consumer_id,
                consumer_name=consumer_name,
                topic=topic,
                offset=start_offset,
                created_at=now,
            )
            logger.info(
                "Consumer '%s' subscribed to '%s' (offset=%d)",
                consumer_name,
                topic,
                start_offset,
            )
            return consumer
        except sqlite3.Error as e:
            raise SubscriptionError(
                f"Failed to subscribe '{consumer_name}' to '{topic}': {e}"
            ) from e
        finally:
            conn.close()

    def unsubscribe(self, consumer_name: str, topic: str) -> None:
        """Unsubscribe a consumer from a topic.

        Args:
            consumer_name: Name of the consumer.
            topic: Name of the topic.

        Raises:
            ConsumerNotFoundError: If the subscription does not exist.
        """
        conn = self._get_connection()
        try:
            cursor = conn.execute(
                "DELETE FROM sw_pubsub_consumers WHERE consumer_name = ? AND topic = ?",
                (consumer_name, topic),
            )
            if cursor.rowcount == 0:
                raise ConsumerNotFoundError(
                    f"Consumer '{consumer_name}' not subscribed to '{topic}'"
                )
            conn.commit()
            logger.info(
                "Consumer '%s' unsubscribed from '%s'",
                consumer_name,
                topic,
            )
        except ConsumerNotFoundError:
            raise
        except sqlite3.Error as e:
            raise SubscriptionError(
                f"Failed to unsubscribe '{consumer_name}' from '{topic}': {e}"
            ) from e
        finally:
            conn.close()

    def consume(
        self,
        topic: str,
        consumer_name: str,
        max_messages: int = 10,
    ) -> List[PubSubMessage]:
        """Consume new messages from a topic for a specific consumer.

        Returns messages with IDs greater than the consumer's current
        offset. The consumer's offset is updated after consumption.

        Args:
            topic: Name of the topic.
            consumer_name: Name of the consumer.
            max_messages: Maximum number of messages to return.

        Returns:
            A list of new PubSubMessage objects.

        Raises:
            ConsumerNotFoundError: If the consumer is not subscribed.
            PubSubError: If a database error occurs.
        """
        conn = self._get_connection()
        try:
            # Get consumer offset
            row = conn.execute(
                "SELECT id, consumer_name, topic, offset, created_at "
                "FROM sw_pubsub_consumers WHERE consumer_name = ? AND topic = ?",
                (consumer_name, topic),
            ).fetchone()

            if not row:
                raise ConsumerNotFoundError(
                    f"Consumer '{consumer_name}' not subscribed to '{topic}'"
                )

            consumer = Consumer.from_row(row)
            now = time.time()

            # Get messages after the consumer's offset, excluding expired
            rows = conn.execute(
                "SELECT id, topic, payload, created_at, expires_at "
                "FROM sw_pubsub_messages "
                "WHERE topic = ? AND id > ? AND (expires_at IS NULL OR expires_at > ?) "
                "ORDER BY id ASC LIMIT ?",
                (topic, consumer.offset, now, max_messages),
            ).fetchall()

            messages = [PubSubMessage.from_row(r) for r in rows]

            if messages:
                # Update consumer offset to the last consumed message ID
                last_id = messages[-1].id
                conn.execute(
                    "UPDATE sw_pubsub_consumers SET offset = ? WHERE id = ?",
                    (last_id, consumer.id),
                )
                conn.commit()
                logger.debug(
                    "Consumer '%s' consumed %d messages from '%s' (offset: %d -> %d)",
                    consumer_name,
                    len(messages),
                    topic,
                    consumer.offset,
                    last_id,
                )

            return messages
        except ConsumerNotFoundError:
            raise
        except sqlite3.Error as e:
            raise PubSubError(
                f"Failed to consume from '{topic}' for '{consumer_name}': {e}"
            ) from e
        finally:
            conn.close()

    def peek(
        self,
        topic: str,
        max_messages: int = 10,
        offset: int = 0,
    ) -> List[PubSubMessage]:
        """Peek at messages in a topic without updating any consumer offset.

        This is useful for inspecting messages or ephemeral consumption.

        Args:
            topic: Name of the topic.
            max_messages: Maximum number of messages to return.
            offset: Starting message ID (0 = from the beginning).

        Returns:
            A list of PubSubMessage objects.
        """
        conn = self._get_connection()
        try:
            now = time.time()
            rows = conn.execute(
                "SELECT id, topic, payload, created_at, expires_at "
                "FROM sw_pubsub_messages "
                "WHERE topic = ? AND id > ? AND (expires_at IS NULL OR expires_at > ?) "
                "ORDER BY id ASC LIMIT ?",
                (topic, offset, now, max_messages),
            ).fetchall()
            return [PubSubMessage.from_row(r) for r in rows]
        except sqlite3.Error as e:
            raise PubSubError(f"Failed to peek topic '{topic}': {e}") from e
        finally:
            conn.close()

    def get_consumer_info(self, consumer_name: str, topic: str) -> Optional[Consumer]:
        """Get information about a consumer subscription.

        Args:
            consumer_name: Name of the consumer.
            topic: Name of the topic.

        Returns:
            A Consumer object if found, None otherwise.
        """
        conn = self._get_connection()
        try:
            row = conn.execute(
                "SELECT id, consumer_name, topic, offset, created_at "
                "FROM sw_pubsub_consumers WHERE consumer_name = ? AND topic = ?",
                (consumer_name, topic),
            ).fetchone()
            return Consumer.from_row(row) if row else None
        except sqlite3.Error as e:
            logger.error("Failed to get consumer info: %s", e)
            return None
        finally:
            conn.close()

    def list_consumers(self, topic: Optional[str] = None) -> List[Consumer]:
        """List all consumers, optionally filtered by topic.

        Args:
            topic: Optional topic name to filter by.

        Returns:
            A list of Consumer objects.
        """
        conn = self._get_connection()
        try:
            if topic:
                rows = conn.execute(
                    "SELECT id, consumer_name, topic, offset, created_at "
                    "FROM sw_pubsub_consumers WHERE topic = ? ORDER BY consumer_name",
                    (topic,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT id, consumer_name, topic, offset, created_at "
                    "FROM sw_pubsub_consumers ORDER BY topic, consumer_name"
                ).fetchall()
            return [Consumer.from_row(r) for r in rows]
        except sqlite3.Error as e:
            raise PubSubError(f"Failed to list consumers: {e}") from e
        finally:
            conn.close()

    def get_message_count(self, topic: str) -> int:
        """Get the total number of non-expired messages in a topic.

        Args:
            topic: Name of the topic.

        Returns:
            The number of active messages.
        """
        conn = self._get_connection()
        try:
            now = time.time()
            row = conn.execute(
                "SELECT COUNT(*) FROM sw_pubsub_messages "
                "WHERE topic = ? AND (expires_at IS NULL OR expires_at > ?)",
                (topic, now),
            ).fetchone()
            return row[0] if row else 0
        except sqlite3.Error as e:
            logger.error("Failed to get message count for topic '%s': %s", topic, e)
            return 0
        finally:
            conn.close()

    def purge_expired(self) -> int:
        """Remove all expired messages from all topics.

        Returns:
            The number of expired messages removed.
        """
        conn = self._get_connection()
        try:
            now = time.time()
            cursor = conn.execute(
                "DELETE FROM sw_pubsub_messages WHERE expires_at IS NOT NULL AND expires_at <= ?",
                (now,),
            )
            count = cursor.rowcount
            conn.commit()
            if count > 0:
                logger.info("Purged %d expired pubsub messages", count)
            return count
        except sqlite3.Error as e:
            raise PubSubError(f"Failed to purge expired messages: {e}") from e
        finally:
            conn.close()

    def purge_topic(self, topic: str) -> int:
        """Remove all messages from a topic.

        Args:
            topic: Name of the topic to purge.

        Returns:
            The number of messages removed.
        """
        conn = self._get_connection()
        try:
            cursor = conn.execute(
                "DELETE FROM sw_pubsub_messages WHERE topic = ?", (topic,)
            )
            count = cursor.rowcount
            conn.commit()
            logger.info("Purged %d messages from topic '%s'", count, topic)
            return count
        except sqlite3.Error as e:
            raise PubSubError(f"Failed to purge topic '{topic}': {e}") from e
        finally:
            conn.close()
