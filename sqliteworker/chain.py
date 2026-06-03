"""
Queue chaining logic for SQLiteWorker.

Implements automatic job chaining where the successful completion of a
job in one queue triggers the enqueueing of a new job in another queue.
Chain rules can filter by handler name and use result placeholders.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from typing import Any, Dict, List, Optional

from sqliteworker.exceptions import ChainError
from sqliteworker.core.models import ChainRule

logger = logging.getLogger(__name__)

_CREATE_CHAIN_RULES_TABLE = """
CREATE TABLE IF NOT EXISTS sw_chain_rules (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_queue TEXT NOT NULL,
    dest_queue TEXT NOT NULL,
    dest_handler TEXT NOT NULL,
    dest_payload TEXT NOT NULL DEFAULT '{}',
    filter_handler TEXT,
    created_at REAL NOT NULL
);
"""


class ChainManager:
    """Manages queue chaining rules.

    Chain rules define automatic transitions: when a job completes
    successfully in a source queue, a new job is enqueued into a
    destination queue. Rules can optionally filter by handler name.

    Attributes:
        db_path: Path to the SQLite database file.
    """

    def __init__(self, db_path: str):
        """Initialize the ChainManager.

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
        return conn

    def init_schema(self) -> None:
        """Initialize the chain rules schema in the database."""
        conn = self._get_connection()
        try:
            conn.execute(_CREATE_CHAIN_RULES_TABLE)
            conn.commit()
            logger.info("Chain schema initialized")
        finally:
            conn.close()

    def add_rule(
        self,
        source_queue: str,
        dest_queue: str,
        dest_handler: str,
        dest_payload: Optional[Dict[str, Any]] = None,
        filter_handler: Optional[str] = None,
    ) -> ChainRule:
        """Add a new chain rule.

        Args:
            source_queue: Source queue to watch for completed jobs.
            dest_queue: Destination queue to enqueue into.
            dest_handler: Handler name for the chained job.
            dest_payload: Payload template (supports {result} placeholder).
            filter_handler: Optional handler name filter.

        Returns:
            The created ChainRule object.

        Raises:
            ChainError: If a database error occurs.
        """
        now = time.time()
        payload_json = json.dumps(dest_payload or {}, default=str)

        conn = self._get_connection()
        try:
            cursor = conn.execute(
                "INSERT INTO sw_chain_rules "
                "(source_queue, dest_queue, dest_handler, dest_payload, filter_handler, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (source_queue, dest_queue, dest_handler, payload_json, filter_handler, now),
            )
            rule_id = cursor.lastrowid
            conn.commit()

            rule = ChainRule(
                id=rule_id,
                source_queue=source_queue,
                dest_queue=dest_queue,
                dest_handler=dest_handler,
                dest_payload=dest_payload or {},
                filter_handler=filter_handler,
                created_at=now,
            )
            logger.info(
                "Added chain rule %d: %s/%s -> %s/%s",
                rule_id,
                source_queue,
                filter_handler or "*",
                dest_queue,
                dest_handler,
            )
            return rule
        except sqlite3.Error as e:
            raise ChainError(f"Failed to add chain rule: {e}") from e
        finally:
            conn.close()

    def remove_rule(self, rule_id: int) -> None:
        """Remove a chain rule.

        Args:
            rule_id: ID of the rule to remove.

        Raises:
            ChainError: If the rule does not exist or a database error occurs.
        """
        conn = self._get_connection()
        try:
            cursor = conn.execute(
                "DELETE FROM sw_chain_rules WHERE id = ?", (rule_id,)
            )
            if cursor.rowcount == 0:
                raise ChainError(f"Chain rule {rule_id} not found")
            conn.commit()
            logger.info("Removed chain rule %d", rule_id)
        except ChainError:
            raise
        except sqlite3.Error as e:
            raise ChainError(f"Failed to remove chain rule {rule_id}: {e}") from e
        finally:
            conn.close()

    def get_rule(self, rule_id: int) -> ChainRule:
        """Get a chain rule by ID.

        Args:
            rule_id: ID of the rule.

        Returns:
            The ChainRule object.

        Raises:
            ChainError: If the rule does not exist.
        """
        conn = self._get_connection()
        try:
            row = conn.execute(
                "SELECT id, source_queue, dest_queue, dest_handler, dest_payload, "
                "filter_handler, created_at FROM sw_chain_rules WHERE id = ?",
                (rule_id,),
            ).fetchone()
            if not row:
                raise ChainError(f"Chain rule {rule_id} not found")
            return ChainRule.from_row(row)
        except ChainError:
            raise
        except sqlite3.Error as e:
            raise ChainError(f"Failed to get chain rule {rule_id}: {e}") from e
        finally:
            conn.close()

    def list_rules(self, source_queue: Optional[str] = None) -> List[ChainRule]:
        """List chain rules, optionally filtered by source queue.

        Args:
            source_queue: Optional source queue name to filter by.

        Returns:
            A list of ChainRule objects.
        """
        conn = self._get_connection()
        try:
            if source_queue:
                rows = conn.execute(
                    "SELECT id, source_queue, dest_queue, dest_handler, dest_payload, "
                    "filter_handler, created_at FROM sw_chain_rules "
                    "WHERE source_queue = ? ORDER BY id",
                    (source_queue,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT id, source_queue, dest_queue, dest_handler, dest_payload, "
                    "filter_handler, created_at FROM sw_chain_rules ORDER BY id"
                ).fetchall()
            return [ChainRule.from_row(row) for row in rows]
        except sqlite3.Error as e:
            raise ChainError(f"Failed to list chain rules: {e}") from e
        finally:
            conn.close()

    def get_rules_for_queue(
        self,
        queue_name: str,
        handler_name: Optional[str] = None,
    ) -> List[ChainRule]:
        """Get chain rules that apply to a specific queue and handler.

        Returns rules where the source queue matches and either the
        filter_handler is NULL (matches all handlers) or matches the
        given handler name.

        Args:
            queue_name: Source queue name.
            handler_name: Optional handler name to match against filters.

        Returns:
            A list of matching ChainRule objects.
        """
        conn = self._get_connection()
        try:
            rows = conn.execute(
                "SELECT id, source_queue, dest_queue, dest_handler, dest_payload, "
                "filter_handler, created_at FROM sw_chain_rules "
                "WHERE source_queue = ? AND (filter_handler IS NULL OR filter_handler = ?)",
                (queue_name, handler_name),
            ).fetchall()
            return [ChainRule.from_row(row) for row in rows]
        except sqlite3.Error as e:
            logger.error("Failed to get chain rules for queue '%s': %s", queue_name, e)
            return []
        finally:
            conn.close()

    def clear_rules(self, source_queue: Optional[str] = None) -> int:
        """Remove chain rules, optionally filtered by source queue.

        Args:
            source_queue: Optional source queue name to filter by.

        Returns:
            The number of rules removed.
        """
        conn = self._get_connection()
        try:
            if source_queue:
                cursor = conn.execute(
                    "DELETE FROM sw_chain_rules WHERE source_queue = ?",
                    (source_queue,),
                )
            else:
                cursor = conn.execute("DELETE FROM sw_chain_rules")
            count = cursor.rowcount
            conn.commit()
            logger.info("Cleared %d chain rules", count)
            return count
        except sqlite3.Error as e:
            raise ChainError(f"Failed to clear chain rules: {e}") from e
        finally:
            conn.close()
