"""
Cron-based periodic job scheduling for SQLiteWorker.

Provides a cron scheduler that evaluates cron expressions to determine
when jobs should be enqueued. Supports leader election so that only one
worker instance enqueues cron jobs in a multi-process deployment.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from typing import Any, Dict, List, Optional

from ..exceptions import (
    CronError,
    CronScheduleNotFoundError,
    InvalidCronExpressionError,
)
from .models import CronSchedule

logger = logging.getLogger(__name__)

_CREATE_CRON_TABLE = """
CREATE TABLE IF NOT EXISTS sw_cron_schedules (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    name TEXT NOT NULL UNIQUE,
    cron_expression TEXT NOT NULL,
    handler_name TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}',
    queue_name TEXT NOT NULL DEFAULT 'default',
    enabled INTEGER NOT NULL DEFAULT 1,
    last_run_at REAL,
    next_run_at REAL,
    created_at REAL NOT NULL
);
"""

_CREATE_CRON_LEADER_TABLE = """
CREATE TABLE IF NOT EXISTS sw_cron_leader (
    instance_id TEXT PRIMARY KEY,
    acquired_at REAL NOT NULL,
    expires_at REAL NOT NULL
);
"""


def _parse_cron_field(field: str, min_val: int, max_val: int) -> List[int]:
    """Parse a single cron field into a list of matching values.

    Supports: *, specific values, ranges (1-5), steps (*/5), and
    combinations (1,3-5,*/10).

    Args:
        field: The cron field string to parse.
        min_val: Minimum valid value for this field.
        max_val: Maximum valid value for this field.

    Returns:
        A sorted list of integer values that match the field expression.

    Raises:
        InvalidCronExpressionError: If the field syntax is invalid.
    """
    result = set()

    for part in field.split(","):
        part = part.strip()
        if not part:
            continue

        if part == "*":
            result.update(range(min_val, max_val + 1))
        elif part.startswith("*/"):
            try:
                step = int(part[2:])
                if step <= 0:
                    raise ValueError(f"Step must be positive, got {step}")
                for v in range(min_val, max_val + 1, step):
                    result.add(v)
            except ValueError as e:
                raise InvalidCronExpressionError(
                    f"Invalid cron step expression '{part}': {e}"
                ) from e
        elif "-" in part:
            try:
                range_parts = part.split("-")
                if len(range_parts) != 2:
                    raise ValueError(f"Invalid range: {part}")
                start = int(range_parts[0])
                end = int(range_parts[1])
                if start > end:
                    raise ValueError(f"Range start > end: {part}")
                result.update(range(start, end + 1))
            except ValueError as e:
                raise InvalidCronExpressionError(
                    f"Invalid cron range expression '{part}': {e}"
                ) from e
        else:
            try:
                val = int(part)
                if val < min_val or val > max_val:
                    raise ValueError(
                        f"Value {val} out of range [{min_val}, {max_val}]"
                    )
                result.add(val)
            except ValueError as e:
                raise InvalidCronExpressionError(
                    f"Invalid cron value '{part}': {e}"
                ) from e

    return sorted(result)


def parse_cron_expression(expression: str) -> Dict[str, List[int]]:
    """Parse a standard 5-field cron expression.

    Fields: minute (0-59), hour (0-23), day_of_month (1-31),
            month (1-12), day_of_week (0-6, 0=Sunday).

    Args:
        expression: A cron expression string (e.g., '*/5 * * * *').

    Returns:
        A dict with keys 'minute', 'hour', 'day_of_month', 'month',
        'day_of_week', each mapping to a list of matching integers.

    Raises:
        InvalidCronExpressionError: If the expression is invalid.
    """
    parts = expression.strip().split()
    if len(parts) != 5:
        raise InvalidCronExpressionError(
            f"Cron expression must have 5 fields, got {len(parts)}: '{expression}'"
        )

    try:
        return {
            "minute": _parse_cron_field(parts[0], 0, 59),
            "hour": _parse_cron_field(parts[1], 0, 23),
            "day_of_month": _parse_cron_field(parts[2], 1, 31),
            "month": _parse_cron_field(parts[3], 1, 12),
            "day_of_week": _parse_cron_field(parts[4], 0, 6),
        }
    except InvalidCronExpressionError:
        raise
    except Exception as e:
        raise InvalidCronExpressionError(
            f"Failed to parse cron expression '{expression}': {e}"
        ) from e


def next_occurrence(expression: str, after: Optional[float] = None) -> float:
    """Calculate the next occurrence time for a cron expression.

    Iterates minute-by-minute from the given time (or now) to find
    the next time that matches the cron expression.

    Args:
        expression: A cron expression string.
        after: Unix timestamp to search from (defaults to now).

    Returns:
        Unix timestamp of the next occurrence.

    Raises:
        InvalidCronExpressionError: If the expression is invalid.
    """
    parsed = parse_cron_expression(expression)

    if after is None:
        after = time.time()

    # Start from the next minute boundary
    t = int(after) + 60 - (int(after) % 60)

    # Search up to 2 years ahead
    max_iterations = 365 * 24 * 60 * 2
    for _ in range(max_iterations):
        dt = time.localtime(t)
        if (
            dt.tm_min in parsed["minute"]
            and dt.tm_hour in parsed["hour"]
            and dt.tm_mday in parsed["day_of_month"]
            and dt.tm_mon in parsed["month"]
            and dt.tm_wday in parsed["day_of_week"]
        ):
            return float(t)
        t += 60

    raise CronError(
        f"Could not find next occurrence for '{expression}' within 2 years"
    )


class CronScheduler:
    """Cron-based periodic job scheduler backed by SQLite.

    Manages cron schedules and evaluates them to determine when jobs
    should be enqueued. Supports leader election for multi-process
    deployments.

    Attributes:
        db_path: Path to the SQLite database file.
    """

    def __init__(self, db_path: str):
        """Initialize the CronScheduler.

        Args:
            db_path: Path to the SQLite database file.
        """
        self.db_path = db_path
        self._instance_id = f"cron-{id(self)}-{time.time()}"
        self._is_leader = False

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
        """Initialize the cron schema in the database."""
        conn = self._get_connection()
        try:
            conn.execute(_CREATE_CRON_TABLE)
            conn.execute(_CREATE_CRON_LEADER_TABLE)
            conn.commit()
            logger.info("Cron schema initialized")
        finally:
            conn.close()

    # --- Schedule Management ---

    def add_schedule(
        self,
        name: str,
        cron_expression: str,
        handler_name: str,
        payload: Optional[Dict[str, Any]] = None,
        queue_name: str = "default",
        enabled: bool = True,
    ) -> CronSchedule:
        """Add a new cron schedule.

        Args:
            name: Unique name for the schedule.
            cron_expression: Cron expression defining the schedule.
            handler_name: Name of the handler function to execute.
            payload: Payload for the handler.
            queue_name: Queue to enqueue the job into.
            enabled: Whether the schedule is initially active.

        Returns:
            The created CronSchedule object.

        Raises:
            InvalidCronExpressionError: If the cron expression is invalid.
            CronError: If a schedule with this name already exists.
        """
        # Validate the cron expression
        parse_cron_expression(cron_expression)

        now = time.time()
        next_run = next_occurrence(cron_expression, now)
        payload_json = json.dumps(payload or {}, default=str)

        conn = self._get_connection()
        try:
            try:
                cursor = conn.execute(
                    "INSERT INTO sw_cron_schedules "
                    "(name, cron_expression, handler_name, payload, queue_name, "
                    "enabled, last_run_at, next_run_at, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, NULL, ?, ?)",
                    (name, cron_expression, handler_name, payload_json,
                     queue_name, 1 if enabled else 0, next_run, now),
                )
                schedule_id = cursor.lastrowid
                conn.commit()
            except sqlite3.IntegrityError:
                raise CronError(f"Cron schedule '{name}' already exists")

            schedule = CronSchedule(
                id=schedule_id,
                name=name,
                cron_expression=cron_expression,
                handler_name=handler_name,
                payload=payload or {},
                queue_name=queue_name,
                enabled=enabled,
                next_run_at=next_run,
                created_at=now,
            )
            logger.info(
                "Added cron schedule '%s': %s -> %s (next_run=%s)",
                name,
                cron_expression,
                handler_name,
                time.ctime(next_run),
            )
            return schedule
        except (CronError, InvalidCronExpressionError):
            raise
        except sqlite3.Error as e:
            raise CronError(f"Failed to add cron schedule '{name}': {e}") from e
        finally:
            conn.close()

    def remove_schedule(self, name: str) -> None:
        """Remove a cron schedule.

        Args:
            name: Name of the schedule to remove.

        Raises:
            CronScheduleNotFoundError: If the schedule does not exist.
        """
        conn = self._get_connection()
        try:
            cursor = conn.execute(
                "DELETE FROM sw_cron_schedules WHERE name = ?", (name,)
            )
            if cursor.rowcount == 0:
                raise CronScheduleNotFoundError(
                    f"Cron schedule '{name}' not found"
                )
            conn.commit()
            logger.info("Removed cron schedule: %s", name)
        except CronScheduleNotFoundError:
            raise
        except sqlite3.Error as e:
            raise CronError(f"Failed to remove cron schedule '{name}': {e}") from e
        finally:
            conn.close()

    def get_schedule(self, name: str) -> CronSchedule:
        """Get a cron schedule by name.

        Args:
            name: Name of the schedule.

        Returns:
            The CronSchedule object.

        Raises:
            CronScheduleNotFoundError: If the schedule does not exist.
        """
        conn = self._get_connection()
        try:
            row = conn.execute(
                "SELECT id, name, cron_expression, handler_name, payload, "
                "queue_name, enabled, last_run_at, next_run_at, created_at "
                "FROM sw_cron_schedules WHERE name = ?",
                (name,),
            ).fetchone()
            if not row:
                raise CronScheduleNotFoundError(
                    f"Cron schedule '{name}' not found"
                )
            return CronSchedule.from_row(row)
        except CronScheduleNotFoundError:
            raise
        except sqlite3.Error as e:
            raise CronError(f"Failed to get cron schedule '{name}': {e}") from e
        finally:
            conn.close()

    def list_schedules(self, enabled_only: bool = False) -> List[CronSchedule]:
        """List all cron schedules.

        Args:
            enabled_only: If True, only return enabled schedules.

        Returns:
            A list of CronSchedule objects.
        """
        conn = self._get_connection()
        try:
            if enabled_only:
                rows = conn.execute(
                    "SELECT id, name, cron_expression, handler_name, payload, "
                    "queue_name, enabled, last_run_at, next_run_at, created_at "
                    "FROM sw_cron_schedules WHERE enabled = 1 ORDER BY name"
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT id, name, cron_expression, handler_name, payload, "
                    "queue_name, enabled, last_run_at, next_run_at, created_at "
                    "FROM sw_cron_schedules ORDER BY name"
                ).fetchall()
            return [CronSchedule.from_row(row) for row in rows]
        except sqlite3.Error as e:
            raise CronError(f"Failed to list cron schedules: {e}") from e
        finally:
            conn.close()

    def enable_schedule(self, name: str) -> CronSchedule:
        """Enable a cron schedule.

        Args:
            name: Name of the schedule to enable.

        Returns:
            The updated CronSchedule object.
        """
        return self._set_enabled(name, True)

    def disable_schedule(self, name: str) -> CronSchedule:
        """Disable a cron schedule.

        Args:
            name: Name of the schedule to disable.

        Returns:
            The updated CronSchedule object.
        """
        return self._set_enabled(name, False)

    def _set_enabled(self, name: str, enabled: bool) -> CronSchedule:
        """Set the enabled state of a cron schedule.

        Args:
            name: Name of the schedule.
            enabled: Whether to enable or disable.

        Returns:
            The updated CronSchedule object.
        """
        conn = self._get_connection()
        try:
            cursor = conn.execute(
                "UPDATE sw_cron_schedules SET enabled = ? WHERE name = ?",
                (1 if enabled else 0, name),
            )
            if cursor.rowcount == 0:
                raise CronScheduleNotFoundError(
                    f"Cron schedule '{name}' not found"
                )
            conn.commit()
            return self.get_schedule(name)
        except CronScheduleNotFoundError:
            raise
        except sqlite3.Error as e:
            raise CronError(f"Failed to update cron schedule '{name}': {e}") from e
        finally:
            conn.close()

    # --- Leader Election ---

    def acquire_leadership(self, ttl: float = 15.0) -> bool:
        """Attempt to become the cron leader.

        Only the leader instance will evaluate and enqueue cron jobs.
        Leadership is held for a limited time and must be renewed.

        Args:
            ttl: Time-to-live for leadership in seconds.

        Returns:
            True if leadership was acquired, False otherwise.
        """
        conn = self._get_connection()
        try:
            now = time.time()
            expires_at = now + ttl

            # Try to become leader
            try:
                conn.execute(
                    "INSERT INTO sw_cron_leader (instance_id, acquired_at, expires_at) "
                    "VALUES (?, ?, ?)",
                    (self._instance_id, now, expires_at),
                )
                conn.commit()
                self._is_leader = True
                logger.info("Acquired cron leadership (instance=%s)", self._instance_id)
                return True
            except sqlite3.IntegrityError:
                # Leadership is held by someone else -- check if expired
                row = conn.execute(
                    "SELECT instance_id, expires_at FROM sw_cron_leader",
                ).fetchone()

                if row and row[1] <= now:
                    # Leader expired, try to take over
                    cursor = conn.execute(
                        "UPDATE sw_cron_leader SET instance_id = ?, acquired_at = ?, expires_at = ? "
                        "WHERE expires_at <= ?",
                        (self._instance_id, now, expires_at, now),
                    )
                    if cursor.rowcount > 0:
                        conn.commit()
                        self._is_leader = True
                        logger.info(
                            "Took over cron leadership from expired instance '%s'",
                            row[0],
                        )
                        return True

                self._is_leader = False
                return False
        except sqlite3.Error as e:
            logger.error("Failed to acquire cron leadership: %s", e)
            self._is_leader = False
            return False
        finally:
            conn.close()

    def renew_leadership(self, ttl: float = 15.0) -> bool:
        """Renew the current leadership.

        Args:
            ttl: New time-to-live for leadership in seconds.

        Returns:
            True if leadership was renewed, False if we are no longer leader.
        """
        if not self._is_leader:
            return False

        conn = self._get_connection()
        try:
            now = time.time()
            expires_at = now + ttl
            cursor = conn.execute(
                "UPDATE sw_cron_leader SET expires_at = ? "
                "WHERE instance_id = ?",
                (expires_at, self._instance_id),
            )
            if cursor.rowcount > 0:
                conn.commit()
                return True
            else:
                self._is_leader = False
                return False
        except sqlite3.Error as e:
            logger.error("Failed to renew cron leadership: %s", e)
            self._is_leader = False
            return False
        finally:
            conn.close()

    def release_leadership(self) -> None:
        """Release the current leadership."""
        if not self._is_leader:
            return

        conn = self._get_connection()
        try:
            conn.execute(
                "DELETE FROM sw_cron_leader WHERE instance_id = ?",
                (self._instance_id,),
            )
            conn.commit()
            self._is_leader = False
            logger.info("Released cron leadership")
        except sqlite3.Error as e:
            logger.error("Failed to release cron leadership: %s", e)
        finally:
            conn.close()

    @property
    def is_leader(self) -> bool:
        """Check whether this instance is the current cron leader.

        Returns:
            True if this instance holds leadership, False otherwise.
        """
        return self._is_leader

    # --- Job Evaluation ---

    def get_due_schedules(self) -> List[CronSchedule]:
        """Get all enabled schedules that are due for execution.

        A schedule is due if its next_run_at time has passed and it is
        enabled. This method should only be called by the leader instance.

        Returns:
            A list of due CronSchedule objects.
        """
        now = time.time()
        conn = self._get_connection()
        try:
            rows = conn.execute(
                "SELECT id, name, cron_expression, handler_name, payload, "
                "queue_name, enabled, last_run_at, next_run_at, created_at "
                "FROM sw_cron_schedules "
                "WHERE enabled = 1 AND next_run_at IS NOT NULL AND next_run_at <= ?",
                (now,),
            ).fetchall()
            return [CronSchedule.from_row(row) for row in rows]
        except sqlite3.Error as e:
            raise CronError(f"Failed to get due schedules: {e}") from e
        finally:
            conn.close()

    def mark_schedule_executed(self, schedule_id: int) -> None:
        """Mark a schedule as having been executed and compute next run time.

        Args:
            schedule_id: ID of the schedule that was executed.

        Raises:
            CronError: If a database error occurs.
        """
        conn = self._get_connection()
        try:
            # Get the schedule's cron expression
            row = conn.execute(
                "SELECT cron_expression FROM sw_cron_schedules WHERE id = ?",
                (schedule_id,),
            ).fetchone()

            if not row:
                logger.warning("Schedule %d not found for marking execution", schedule_id)
                return

            now = time.time()
            next_run = next_occurrence(row[0], now)

            conn.execute(
                "UPDATE sw_cron_schedules SET last_run_at = ?, next_run_at = ? "
                "WHERE id = ?",
                (now, next_run, schedule_id),
            )
            conn.commit()
            logger.debug(
                "Schedule %d executed, next run at %s",
                schedule_id,
                time.ctime(next_run),
            )
        except sqlite3.Error as e:
            raise CronError(
                f"Failed to mark schedule {schedule_id} as executed: {e}"
            ) from e
        finally:
            conn.close()
