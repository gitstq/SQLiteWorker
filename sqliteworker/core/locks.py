"""
Named locks and rate limiting for SQLiteWorker.

Provides distributed locking and token-bucket rate limiting backed by
SQLite tables. Locks support expiration and are safe for concurrent
access across multiple processes using SQLite's built-in locking.
"""

from __future__ import annotations

import logging
import sqlite3
import time
import uuid
from typing import Optional

from ..exceptions import LockAcquisitionError, LockError, LockNotHeldError, RateLimitError

logger = logging.getLogger(__name__)

_CREATE_LOCKS_TABLE = """
CREATE TABLE IF NOT EXISTS sw_locks (
    name TEXT PRIMARY KEY,
    owner TEXT NOT NULL,
    acquired_at REAL NOT NULL,
    expires_at REAL NOT NULL
);
"""

_CREATE_RATE_LIMITS_TABLE = """
CREATE TABLE IF NOT EXISTS sw_rate_limits (
    key TEXT PRIMARY KEY,
    tokens REAL NOT NULL DEFAULT 0,
    max_tokens REAL NOT NULL DEFAULT 10,
    refill_rate REAL NOT NULL DEFAULT 1.0,
    last_refill REAL NOT NULL
);
"""


class NamedLock:
    """Manages distributed named locks backed by SQLite.

    Locks are identified by name and owned by a unique owner string.
    They support optional expiration to prevent deadlocks if a process
    crashes while holding a lock.

    Attributes:
        db_path: Path to the SQLite database file.
    """

    def __init__(self, db_path: str):
        """Initialize the NamedLock manager.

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
        """Initialize the locks schema in the database."""
        conn = self._get_connection()
        try:
            conn.execute(_CREATE_LOCKS_TABLE)
            conn.execute(_CREATE_RATE_LIMITS_TABLE)
            conn.commit()
            logger.info("Locks schema initialized")
        finally:
            conn.close()

    def acquire(
        self,
        name: str,
        owner: Optional[str] = None,
        ttl: float = 30.0,
        wait: float = 0.0,
        retry_interval: float = 0.1,
    ) -> bool:
        """Acquire a named lock.

        Attempts to acquire the lock immediately. If the lock is held by
        another owner and has not expired, the acquisition fails unless
        wait > 0, in which case it retries until the wait timeout.

        Args:
            name: Unique name of the lock.
            owner: Identifier for the lock owner (auto-generated if None).
            ttl: Time-to-live for the lock in seconds (0 = no expiration).
            wait: Maximum time to wait for lock acquisition in seconds.
            retry_interval: Time between retry attempts in seconds.

        Returns:
            True if the lock was acquired, False otherwise.

        Raises:
            LockError: If a database error occurs.
        """
        if owner is None:
            owner = f"{uuid.uuid4()}"

        deadline = time.time() + wait if wait > 0 else 0

        while True:
            conn = self._get_connection()
            try:
                now = time.time()
                expires_at = now + ttl if ttl > 0 else 9999999999.0

                # Try to acquire: insert or update if expired
                # First, try to insert
                try:
                    conn.execute(
                        "INSERT INTO sw_locks (name, owner, acquired_at, expires_at) "
                        "VALUES (?, ?, ?, ?)",
                        (name, owner, now, expires_at),
                    )
                    conn.commit()
                    logger.debug("Lock '%s' acquired by '%s' (ttl=%.1f)", name, owner, ttl)
                    return True
                except sqlite3.IntegrityError:
                    # Lock already exists, check if it's expired
                    row = conn.execute(
                        "SELECT owner, expires_at FROM sw_locks WHERE name = ?",
                        (name,),
                    ).fetchone()

                    if row is None:
                        # Lock was deleted between our checks, retry
                        continue

                    current_owner, current_expires = row

                    if current_expires <= now or current_owner == owner:
                        # Lock is expired or we already own it -- take it
                        cursor = conn.execute(
                            "UPDATE sw_locks SET owner = ?, acquired_at = ?, expires_at = ? "
                            "WHERE name = ? AND (expires_at <= ? OR owner = ?)",
                            (owner, now, expires_at, name, now, owner),
                        )
                        if cursor.rowcount > 0:
                            conn.commit()
                            logger.debug(
                                "Lock '%s' re-acquired by '%s' (was expired/owned)",
                                name,
                                owner,
                            )
                            return True
                    else:
                        # Lock is held by someone else
                        if deadline > 0 and time.time() < deadline:
                            conn.close()
                            time.sleep(retry_interval)
                            continue
                        else:
                            logger.debug(
                                "Lock '%s' not available (held by '%s')",
                                name,
                                current_owner,
                            )
                            return False

            except sqlite3.Error as e:
                raise LockError(f"Failed to acquire lock '{name}': {e}") from e
            finally:
                conn.close()

            # Should not reach here normally, but break to avoid infinite loop
            if deadline <= 0:
                return False

    def release(self, name: str, owner: Optional[str] = None) -> bool:
        """Release a named lock.

        Only the lock owner can release the lock, unless owner is None
        in which case any holder can release it.

        Args:
            name: Name of the lock to release.
            owner: Owner identifier (must match to release, unless None).

        Returns:
            True if the lock was released, False otherwise.

        Raises:
            LockNotHeldError: If the lock does not exist.
            LockError: If a database error occurs.
        """
        conn = self._get_connection()
        try:
            if owner is not None:
                cursor = conn.execute(
                    "DELETE FROM sw_locks WHERE name = ? AND owner = ?",
                    (name, owner),
                )
            else:
                cursor = conn.execute(
                    "DELETE FROM sw_locks WHERE name = ?",
                    (name,),
                )

            if cursor.rowcount == 0:
                # Check if lock exists at all
                row = conn.execute(
                    "SELECT owner FROM sw_locks WHERE name = ?",
                    (name,),
                ).fetchone()
                if row is None:
                    raise LockNotHeldError(f"Lock '{name}' is not held")
                else:
                    logger.warning(
                        "Lock '%s' release failed: owner mismatch (expected '%s', actual '%s')",
                        name,
                        owner,
                        row[0],
                    )
                    return False

            conn.commit()
            logger.debug("Lock '%s' released by '%s'", name, owner)
            return True
        except LockNotHeldError:
            raise
        except sqlite3.Error as e:
            raise LockError(f"Failed to release lock '{name}': {e}") from e
        finally:
            conn.close()

    def is_locked(self, name: str) -> bool:
        """Check whether a lock is currently held and not expired.

        Args:
            name: Name of the lock to check.

        Returns:
            True if the lock is held and not expired, False otherwise.
        """
        conn = self._get_connection()
        try:
            row = conn.execute(
                "SELECT expires_at FROM sw_locks WHERE name = ?",
                (name,),
            ).fetchone()
            if row is None:
                return False
            return row[0] > time.time()
        except sqlite3.Error as e:
            logger.error("Failed to check lock '%s': %s", name, e)
            return False
        finally:
            conn.close()

    def get_lock_info(self, name: str):
        """Get information about a lock.

        Args:
            name: Name of the lock.

        Returns:
            A dict with lock information, or None if the lock doesn't exist.
        """
        conn = self._get_connection()
        try:
            row = conn.execute(
                "SELECT name, owner, acquired_at, expires_at FROM sw_locks WHERE name = ?",
                (name,),
            ).fetchone()
            if row is None:
                return None
            return {
                "name": row[0],
                "owner": row[1],
                "acquired_at": row[2],
                "expires_at": row[3],
                "is_expired": row[3] <= time.time(),
            }
        except sqlite3.Error as e:
            logger.error("Failed to get lock info '%s': %s", name, e)
            return None
        finally:
            conn.close()

    def cleanup_expired(self) -> int:
        """Remove all expired locks from the database.

        Returns:
            The number of expired locks removed.
        """
        conn = self._get_connection()
        try:
            now = time.time()
            cursor = conn.execute(
                "DELETE FROM sw_locks WHERE expires_at <= ?", (now,)
            )
            count = cursor.rowcount
            conn.commit()
            if count > 0:
                logger.info("Cleaned up %d expired locks", count)
            return count
        except sqlite3.Error as e:
            raise LockError(f"Failed to cleanup expired locks: {e}") from e
        finally:
            conn.close()


class RateLimiter:
    """Token-bucket rate limiter backed by SQLite.

    Implements the token bucket algorithm where each rate limit key has
    a bucket that refills at a configurable rate up to a maximum capacity.
    Each operation consumes tokens from the bucket.

    Attributes:
        db_path: Path to the SQLite database file.
    """

    def __init__(self, db_path: str):
        """Initialize the RateLimiter.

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
        """Initialize the rate limiter schema in the database."""
        conn = self._get_connection()
        try:
            conn.execute(_CREATE_RATE_LIMITS_TABLE)
            conn.commit()
        finally:
            conn.close()

    def configure(
        self,
        key: str,
        max_tokens: float = 10.0,
        refill_rate: float = 1.0,
    ) -> None:
        """Configure a rate limit bucket.

        Creates or updates the rate limit configuration for a key.

        Args:
            key: Unique identifier for the rate limit (e.g., 'api:send_email').
            max_tokens: Maximum number of tokens in the bucket.
            refill_rate: Number of tokens added per second.

        Raises:
            RateLimitError: If a database error occurs.
        """
        conn = self._get_connection()
        try:
            now = time.time()
            conn.execute(
                "INSERT INTO sw_rate_limits (key, tokens, max_tokens, refill_rate, last_refill) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(key) DO UPDATE SET max_tokens = ?, refill_rate = ?",
                (key, max_tokens, max_tokens, refill_rate, now, max_tokens, refill_rate),
            )
            conn.commit()
            logger.debug(
                "Configured rate limit '%s': max_tokens=%.1f, refill_rate=%.1f",
                key,
                max_tokens,
                refill_rate,
            )
        except sqlite3.Error as e:
            raise RateLimitError(f"Failed to configure rate limit '{key}': {e}") from e
        finally:
            conn.close()

    def check(self, key: str, tokens: float = 1.0) -> bool:
        """Check if tokens are available without consuming them.

        Refills the bucket based on elapsed time and checks if the
        requested number of tokens are available.

        Args:
            key: Unique identifier for the rate limit.
            tokens: Number of tokens to check for.

        Returns:
            True if enough tokens are available, False otherwise.
        """
        conn = self._get_connection()
        try:
            now = time.time()
            row = conn.execute(
                "SELECT tokens, max_tokens, refill_rate, last_refill "
                "FROM sw_rate_limits WHERE key = ?",
                (key,),
            ).fetchone()

            if row is None:
                # No configuration exists -- allow by default
                return True

            current_tokens, max_tokens, refill_rate, last_refill = row
            elapsed = now - last_refill
            available = min(max_tokens, current_tokens + elapsed * refill_rate)

            return available >= tokens
        except sqlite3.Error as e:
            logger.error("Failed to check rate limit '%s': %s", key, e)
            return True  # Fail open on errors
        finally:
            conn.close()

    def consume(self, key: str, tokens: float = 1.0) -> bool:
        """Attempt to consume tokens from a rate limit bucket.

        Refills the bucket based on elapsed time, then attempts to
        consume the requested number of tokens. If insufficient tokens
        are available, the consumption fails and no tokens are deducted.

        Args:
            key: Unique identifier for the rate limit.
            tokens: Number of tokens to consume.

        Returns:
            True if tokens were consumed, False if rate limited.

        Raises:
            RateLimitError: If a database error occurs.
        """
        conn = self._get_connection()
        try:
            now = time.time()
            row = conn.execute(
                "SELECT tokens, max_tokens, refill_rate, last_refill "
                "FROM sw_rate_limits WHERE key = ?",
                (key,),
            ).fetchone()

            if row is None:
                # No configuration exists -- allow by default
                return True

            current_tokens, max_tokens, refill_rate, last_refill = row
            elapsed = now - last_refill
            available = min(max_tokens, current_tokens + elapsed * refill_rate)

            if available >= tokens:
                new_tokens = available - tokens
                conn.execute(
                    "UPDATE sw_rate_limits SET tokens = ?, last_refill = ? WHERE key = ?",
                    (new_tokens, now, key),
                )
                conn.commit()
                logger.debug(
                    "Rate limit '%s': consumed %.1f tokens (%.1f remaining)",
                    key,
                    tokens,
                    new_tokens,
                )
                return True
            else:
                # Update last_refill even if we didn't consume
                conn.execute(
                    "UPDATE sw_rate_limits SET tokens = ?, last_refill = ? WHERE key = ?",
                    (available, now, key),
                )
                conn.commit()
                logger.debug(
                    "Rate limit '%s': rejected (%.1f tokens requested, %.1f available)",
                    key,
                    tokens,
                    available,
                )
                return False
        except sqlite3.Error as e:
            raise RateLimitError(f"Failed to consume rate limit '{key}': {e}") from e
        finally:
            conn.close()

    def get_info(self, key: str) -> Optional[dict]:
        """Get current rate limit information for a key.

        Args:
            key: Unique identifier for the rate limit.

        Returns:
            A dict with rate limit info, or None if not configured.
        """
        conn = self._get_connection()
        try:
            now = time.time()
            row = conn.execute(
                "SELECT tokens, max_tokens, refill_rate, last_refill "
                "FROM sw_rate_limits WHERE key = ?",
                (key,),
            ).fetchone()

            if row is None:
                return None

            current_tokens, max_tokens, refill_rate, last_refill = row
            elapsed = now - last_refill
            available = min(max_tokens, current_tokens + elapsed * refill_rate)

            return {
                "key": key,
                "available_tokens": available,
                "max_tokens": max_tokens,
                "refill_rate": refill_rate,
                "last_refill": last_refill,
            }
        except sqlite3.Error as e:
            logger.error("Failed to get rate limit info '%s': %s", key, e)
            return None
        finally:
            conn.close()

    def reset(self, key: str) -> None:
        """Reset a rate limit bucket to full capacity.

        Args:
            key: Unique identifier for the rate limit.
        """
        conn = self._get_connection()
        try:
            now = time.time()
            conn.execute(
                "UPDATE sw_rate_limits SET tokens = max_tokens, last_refill = ? WHERE key = ?",
                (now, key),
            )
            conn.commit()
            logger.debug("Rate limit '%s' reset", key)
        except sqlite3.Error as e:
            logger.error("Failed to reset rate limit '%s': %s", key, e)
        finally:
            conn.close()
