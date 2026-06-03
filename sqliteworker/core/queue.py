"""
Job queue management for SQLiteWorker.

Provides durable, persistent job queues with support for priority ordering,
retries with exponential backoff, delayed scheduling, dead-letter handling,
and at-least-once delivery semantics. All queue state is stored in SQLite
tables, ensuring durability across process restarts.
"""

from __future__ import annotations

import json
import logging
import sqlite3
import time
from typing import Any, Dict, List, Optional

from ..exceptions import (
    JobNotFoundError,
    MaxRetriesExceededError,
    QueueAlreadyExistsError,
    QueueError,
    QueueNotFoundError,
)
from .models import Job, JobStatus, Queue, QueueStats, QueueType

logger = logging.getLogger(__name__)

# SQL statements for schema initialization
_CREATE_QUEUES_TABLE = """
CREATE TABLE IF NOT EXISTS sw_queues (
    name TEXT PRIMARY KEY,
    queue_type TEXT NOT NULL DEFAULT 'priority',
    max_retries INTEGER NOT NULL DEFAULT 3,
    retry_delay REAL NOT NULL DEFAULT 5.0,
    created_at REAL NOT NULL
);
"""

_CREATE_JOBS_TABLE = """
CREATE TABLE IF NOT EXISTS sw_jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    queue_name TEXT NOT NULL,
    handler_name TEXT NOT NULL,
    payload TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL DEFAULT 'pending',
    priority INTEGER NOT NULL DEFAULT 0,
    attempts INTEGER NOT NULL DEFAULT 0,
    max_retries INTEGER NOT NULL DEFAULT 3,
    retry_delay REAL NOT NULL DEFAULT 5.0,
    scheduled_at REAL NOT NULL DEFAULT 0,
    started_at REAL,
    completed_at REAL,
    failed_at REAL,
    error_message TEXT,
    traceback TEXT,
    result TEXT,
    created_at REAL NOT NULL,
    timeout INTEGER NOT NULL DEFAULT 0,
    chain_queue TEXT,
    chain_handler TEXT,
    chain_payload TEXT,
    unique_key TEXT,
    group_id TEXT,
    FOREIGN KEY (queue_name) REFERENCES sw_queues(name)
);
"""

_CREATE_JOBS_INDEXES = [
    "CREATE INDEX IF NOT EXISTS idx_jobs_queue_status ON sw_jobs(queue_name, status);",
    "CREATE INDEX IF NOT EXISTS idx_jobs_status_scheduled ON sw_jobs(status, scheduled_at, priority);",
    "CREATE INDEX IF NOT EXISTS idx_jobs_unique_key ON sw_jobs(unique_key);",
    "CREATE INDEX IF NOT EXISTS idx_jobs_handler ON sw_jobs(handler_name);",
]


class JobQueue:
    """Manages durable job queues backed by SQLite.

    Supports FIFO, LIFO, and priority-based queue types. Jobs can be
    enqueued with delays, priorities, retry policies, and chain rules.
    Failed jobs are automatically retried with configurable backoff
    and moved to a dead-letter queue after exhausting retries.

    Attributes:
        db_path: Path to the SQLite database file.
    """

    def __init__(self, db_path: str):
        """Initialize the JobQueue.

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
        conn.row_factory = None
        return conn

    def init_schema(self) -> None:
        """Initialize the queue schema in the database.

        Creates the sw_queues and sw_jobs tables along with necessary
        indexes if they do not already exist.
        """
        conn = self._get_connection()
        try:
            conn.execute(_CREATE_QUEUES_TABLE)
            conn.execute(_CREATE_JOBS_TABLE)
            for index_sql in _CREATE_JOBS_INDEXES:
                conn.execute(index_sql)
            conn.commit()
            logger.info("Queue schema initialized")
        finally:
            conn.close()

    # --- Queue Management ---

    def create_queue(
        self,
        name: str,
        queue_type: QueueType = QueueType.PRIORITY,
        max_retries: int = 3,
        retry_delay: float = 5.0,
    ) -> Queue:
        """Create a new named queue.

        Args:
            name: Unique name for the queue.
            queue_type: Type of queue (FIFO, LIFO, or PRIORITY).
            max_retries: Default maximum retry attempts for jobs.
            retry_delay: Default delay between retries in seconds.

        Returns:
            The created Queue object.

        Raises:
            QueueAlreadyExistsError: If a queue with this name already exists.
        """
        conn = self._get_connection()
        try:
            existing = conn.execute(
                "SELECT name FROM sw_queues WHERE name = ?", (name,)
            ).fetchone()
            if existing:
                raise QueueAlreadyExistsError(
                    f"Queue '{name}' already exists"
                )

            now = time.time()
            conn.execute(
                "INSERT INTO sw_queues (name, queue_type, max_retries, retry_delay, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (name, queue_type.value, max_retries, retry_delay, now),
            )
            conn.commit()
            logger.info("Created queue: %s (type=%s)", name, queue_type.value)
            return Queue(
                name=name,
                queue_type=queue_type,
                max_retries=max_retries,
                retry_delay=retry_delay,
                created_at=now,
            )
        except QueueAlreadyExistsError:
            raise
        except sqlite3.Error as e:
            raise QueueError(f"Failed to create queue '{name}': {e}") from e
        finally:
            conn.close()

    def get_queue(self, name: str) -> Queue:
        """Retrieve a queue by name.

        Args:
            name: Name of the queue to retrieve.

        Returns:
            The Queue object.

        Raises:
            QueueNotFoundError: If no queue with this name exists.
        """
        conn = self._get_connection()
        try:
            row = conn.execute(
                "SELECT name, queue_type, max_retries, retry_delay, created_at "
                "FROM sw_queues WHERE name = ?",
                (name,),
            ).fetchone()
            if not row:
                raise QueueNotFoundError(f"Queue '{name}' not found")
            return Queue.from_row(row)
        except QueueNotFoundError:
            raise
        except sqlite3.Error as e:
            raise QueueError(f"Failed to get queue '{name}': {e}") from e
        finally:
            conn.close()

    def list_queues(self) -> List[Queue]:
        """List all registered queues.

        Returns:
            A list of Queue objects.
        """
        conn = self._get_connection()
        try:
            rows = conn.execute(
                "SELECT name, queue_type, max_retries, retry_delay, created_at "
                "FROM sw_queues ORDER BY name"
            ).fetchall()
            return [Queue.from_row(row) for row in rows]
        except sqlite3.Error as e:
            raise QueueError(f"Failed to list queues: {e}") from e
        finally:
            conn.close()

    def delete_queue(self, name: str) -> None:
        """Delete a queue and all its jobs.

        Args:
            name: Name of the queue to delete.

        Raises:
            QueueNotFoundError: If no queue with this name exists.
        """
        conn = self._get_connection()
        try:
            cursor = conn.execute("DELETE FROM sw_queues WHERE name = ?", (name,))
            if cursor.rowcount == 0:
                raise QueueNotFoundError(f"Queue '{name}' not found")
            conn.execute("DELETE FROM sw_jobs WHERE queue_name = ?", (name,))
            conn.commit()
            logger.info("Deleted queue: %s", name)
        except QueueNotFoundError:
            raise
        except sqlite3.Error as e:
            raise QueueError(f"Failed to delete queue '{name}': {e}") from e
        finally:
            conn.close()

    def ensure_queue(self, name: str) -> Queue:
        """Ensure a queue exists, creating it with defaults if it does not.

        Args:
            name: Name of the queue.

        Returns:
            The existing or newly created Queue object.
        """
        try:
            return self.get_queue(name)
        except QueueNotFoundError:
            return self.create_queue(name)

    # --- Job Management ---

    def enqueue(
        self,
        handler_name: str,
        payload: Optional[Dict[str, Any]] = None,
        queue: str = "default",
        priority: int = 0,
        delay: float = 0.0,
        max_retries: Optional[int] = None,
        retry_delay: Optional[float] = None,
        timeout: int = 0,
        unique_key: Optional[str] = None,
        group_id: Optional[str] = None,
        chain_queue: Optional[str] = None,
        chain_handler: Optional[str] = None,
        chain_payload: Optional[Dict[str, Any]] = None,
    ) -> Job:
        """Enqueue a new job.

        Args:
            handler_name: Name of the handler function to execute.
            payload: JSON-serializable payload for the handler.
            queue: Name of the queue to enqueue into.
            priority: Job priority (higher = processed first).
            delay: Delay in seconds before the job becomes available.
            max_retries: Maximum retry attempts (overrides queue default).
            retry_delay: Delay between retries in seconds (overrides queue default).
            timeout: Maximum execution time in seconds (0 = no timeout).
            unique_key: Optional unique key for deduplication.
            group_id: Optional group ID for grouping related jobs.
            chain_queue: Queue to chain to after successful completion.
            chain_handler: Handler for the chained job.
            chain_payload: Payload template for the chained job.

        Returns:
            The enqueued Job object with its assigned ID.
        """
        self.ensure_queue(queue)

        # Handle deduplication
        if unique_key:
            existing = self._find_by_unique_key(unique_key)
            if existing is not None:
                logger.info(
                    "Deduplicated job with unique_key=%s (existing_id=%d)",
                    unique_key,
                    existing.id,
                )
                return existing

        queue_config = self.get_queue(queue)
        if max_retries is None:
            max_retries = queue_config.max_retries
        if retry_delay is None:
            retry_delay = queue_config.retry_delay

        now = time.time()
        scheduled_at = now + delay if delay > 0 else 0.0

        payload_json = json.dumps(payload or {}, default=str)
        chain_payload_json = json.dumps(chain_payload, default=str) if chain_payload else None

        conn = self._get_connection()
        try:
            cursor = conn.execute(
                "INSERT INTO sw_jobs "
                "(queue_name, handler_name, payload, status, priority, attempts, "
                "max_retries, retry_delay, scheduled_at, created_at, timeout, "
                "chain_queue, chain_handler, chain_payload, unique_key, group_id) "
                "VALUES (?, ?, ?, 'pending', ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    queue,
                    handler_name,
                    payload_json,
                    priority,
                    max_retries,
                    retry_delay,
                    scheduled_at,
                    now,
                    timeout,
                    chain_queue,
                    chain_handler,
                    chain_payload_json,
                    unique_key,
                    group_id,
                ),
            )
            job_id = cursor.lastrowid
            conn.commit()

            job = Job(
                id=job_id,
                queue_name=queue,
                handler_name=handler_name,
                payload=payload or {},
                status=JobStatus.PENDING,
                priority=priority,
                max_retries=max_retries,
                retry_delay=retry_delay,
                scheduled_at=scheduled_at,
                created_at=now,
                timeout=timeout,
                chain_queue=chain_queue,
                chain_handler=chain_handler,
                chain_payload=chain_payload,
                unique_key=unique_key,
                group_id=group_id,
            )
            logger.info(
                "Enqueued job %d: handler=%s queue=%s priority=%d delay=%.1f",
                job_id,
                handler_name,
                queue,
                priority,
                delay,
            )
            return job
        except sqlite3.Error as e:
            raise QueueError(f"Failed to enqueue job: {e}") from e
        finally:
            conn.close()

    def dequeue(self, queue: str = "default", limit: int = 1) -> List[Job]:
        """Dequeue available jobs from a queue.

        Claims pending jobs whose scheduled_at time has passed. Jobs are
        claimed atomically using UPDATE ... WHERE to prevent multiple
        workers from claiming the same job.

        Args:
            queue: Name of the queue to dequeue from.
            limit: Maximum number of jobs to dequeue.

        Returns:
            A list of claimed Job objects (may be empty).
        """
        now = time.time()
        queue_config = self.get_queue(queue)
        order = self._get_order_clause(queue_config.queue_type)

        conn = self._get_connection()
        try:
            # Atomically claim jobs
            rows = conn.execute(
                f"SELECT id, queue_name, handler_name, payload, status, priority, "
                f"attempts, max_retries, retry_delay, scheduled_at, started_at, "
                f"completed_at, failed_at, error_message, traceback, result, "
                f"created_at, timeout, chain_queue, chain_handler, chain_payload, "
                f"unique_key, group_id "
                f"FROM sw_jobs "
                f"WHERE queue_name = ? AND status = 'pending' AND (scheduled_at = 0 OR scheduled_at <= ?) "
                f"ORDER BY {order} "
                f"LIMIT ?",
                (queue, now, limit),
            ).fetchall()

            claimed_jobs = []
            for row in rows:
                job_id = row[0]
                cursor = conn.execute(
                    "UPDATE sw_jobs SET status = 'running', started_at = ? "
                    "WHERE id = ? AND status = 'pending'",
                    (now, job_id),
                )
                if cursor.rowcount > 0:
                    job = Job.from_row(row)
                    job.status = JobStatus.RUNNING
                    job.started_at = now
                    claimed_jobs.append(job)

            conn.commit()

            if claimed_jobs:
                logger.debug(
                    "Dequeued %d job(s) from queue '%s'",
                    len(claimed_jobs),
                    queue,
                )
            return claimed_jobs
        except sqlite3.Error as e:
            raise QueueError(f"Failed to dequeue from queue '{queue}': {e}") from e
        finally:
            conn.close()

    def complete_job(self, job_id: int, result: Any = None) -> Job:
        """Mark a job as successfully completed.

        Args:
            job_id: ID of the job to complete.
            result: JSON-serializable result from the handler.

        Returns:
            The updated Job object.

        Raises:
            JobNotFoundError: If the job does not exist.
        """
        now = time.time()
        result_json = json.dumps(result, default=str) if result is not None else None

        conn = self._get_connection()
        try:
            cursor = conn.execute(
                "UPDATE sw_jobs SET status = 'completed', completed_at = ?, result = ? "
                "WHERE id = ? AND status = 'running'",
                (now, result_json, job_id),
            )
            if cursor.rowcount == 0:
                raise JobNotFoundError(f"Job {job_id} not found or not running")

            conn.commit()
            job = self.get_job(job_id)
            logger.info("Completed job %d", job_id)
            return job
        except JobNotFoundError:
            raise
        except sqlite3.Error as e:
            raise QueueError(f"Failed to complete job {job_id}: {e}") from e
        finally:
            conn.close()

    def fail_job(
        self,
        job_id: int,
        error_message: str,
        traceback: Optional[str] = None,
    ) -> Job:
        """Mark a job as failed and handle retries or dead-letter routing.

        If the job has remaining retries, it is set to 'pending' status with
        an exponential backoff delay. If retries are exhausted, it is moved
        to the dead-letter queue.

        Args:
            job_id: ID of the job that failed.
            error_message: Description of the error.
            traceback: Optional exception traceback string.

        Returns:
            The updated Job object.

        Raises:
            JobNotFoundError: If the job does not exist.
        """
        conn = self._get_connection()
        try:
            job = self.get_job(job_id)
            now = time.time()
            new_attempts = job.attempts + 1

            if new_attempts >= job.max_retries:
                # Move to dead letter
                conn.execute(
                    "UPDATE sw_jobs SET status = 'dead_letter', attempts = ?, "
                    "failed_at = ?, error_message = ?, traceback = ? "
                    "WHERE id = ?",
                    (new_attempts, now, error_message, traceback, job_id),
                )
                conn.commit()
                logger.warning(
                    "Job %d moved to dead letter after %d attempts: %s",
                    job_id,
                    new_attempts,
                    error_message,
                )
            else:
                # Retry with exponential backoff
                backoff = job.retry_delay * (2 ** (new_attempts - 1))
                scheduled_at = now + backoff
                conn.execute(
                    "UPDATE sw_jobs SET status = 'pending', attempts = ?, "
                    "failed_at = ?, error_message = ?, traceback = ?, "
                    "scheduled_at = ?, started_at = NULL "
                    "WHERE id = ?",
                    (new_attempts, now, error_message, traceback, scheduled_at, job_id),
                )
                conn.commit()
                logger.info(
                    "Job %d scheduled for retry %d/%d in %.1fs: %s",
                    job_id,
                    new_attempts,
                    job.max_retries,
                    backoff,
                    error_message,
                )

            return self.get_job(job_id)
        except JobNotFoundError:
            raise
        except sqlite3.Error as e:
            raise QueueError(f"Failed to fail job {job_id}: {e}") from e
        finally:
            conn.close()

    def cancel_job(self, job_id: int) -> Job:
        """Cancel a pending or running job.

        Args:
            job_id: ID of the job to cancel.

        Returns:
            The updated Job object.

        Raises:
            JobNotFoundError: If the job does not exist.
        """
        conn = self._get_connection()
        try:
            cursor = conn.execute(
                "UPDATE sw_jobs SET status = 'cancelled' "
                "WHERE id = ? AND status IN ('pending', 'running')",
                (job_id,),
            )
            if cursor.rowcount == 0:
                raise JobNotFoundError(f"Job {job_id} not found or not cancellable")
            conn.commit()
            logger.info("Cancelled job %d", job_id)
            return self.get_job(job_id)
        except JobNotFoundError:
            raise
        except sqlite3.Error as e:
            raise QueueError(f"Failed to cancel job {job_id}: {e}") from e
        finally:
            conn.close()

    def get_job(self, job_id: int) -> Job:
        """Retrieve a job by ID.

        Args:
            job_id: ID of the job to retrieve.

        Returns:
            The Job object.

        Raises:
            JobNotFoundError: If the job does not exist.
        """
        conn = self._get_connection()
        try:
            row = conn.execute(
                "SELECT id, queue_name, handler_name, payload, status, priority, "
                "attempts, max_retries, retry_delay, scheduled_at, started_at, "
                "completed_at, failed_at, error_message, traceback, result, "
                "created_at, timeout, chain_queue, chain_handler, chain_payload, "
                "unique_key, group_id "
                "FROM sw_jobs WHERE id = ?",
                (job_id,),
            ).fetchone()
            if not row:
                raise JobNotFoundError(f"Job {job_id} not found")
            return Job.from_row(row)
        except JobNotFoundError:
            raise
        except sqlite3.Error as e:
            raise QueueError(f"Failed to get job {job_id}: {e}") from e
        finally:
            conn.close()

    def list_jobs(
        self,
        queue: Optional[str] = None,
        status: Optional[JobStatus] = None,
        handler: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> List[Job]:
        """List jobs with optional filtering.

        Args:
            queue: Filter by queue name.
            status: Filter by job status.
            handler: Filter by handler name.
            limit: Maximum number of jobs to return.
            offset: Number of jobs to skip.

        Returns:
            A list of Job objects matching the filters.
        """
        conditions = []
        params: list = []

        if queue:
            conditions.append("queue_name = ?")
            params.append(queue)
        if status:
            conditions.append("status = ?")
            params.append(status.value)
        if handler:
            conditions.append("handler_name = ?")
            params.append(handler)

        where_clause = " AND ".join(conditions) if conditions else "1=1"
        params.extend([limit, offset])

        conn = self._get_connection()
        try:
            rows = conn.execute(
                f"SELECT id, queue_name, handler_name, payload, status, priority, "
                f"attempts, max_retries, retry_delay, scheduled_at, started_at, "
                f"completed_at, failed_at, error_message, traceback, result, "
                f"created_at, timeout, chain_queue, chain_handler, chain_payload, "
                f"unique_key, group_id "
                f"FROM sw_jobs WHERE {where_clause} "
                f"ORDER BY id DESC LIMIT ? OFFSET ?",
                params,
            ).fetchall()
            return [Job.from_row(row) for row in rows]
        except sqlite3.Error as e:
            raise QueueError(f"Failed to list jobs: {e}") from e
        finally:
            conn.close()

    # --- Dead Letter Queue ---

    def list_dead_letter_jobs(self, queue: Optional[str] = None, limit: int = 100) -> List[Job]:
        """List jobs in the dead-letter queue.

        Args:
            queue: Optional queue name to filter by.
            limit: Maximum number of jobs to return.

        Returns:
            A list of dead-letter Job objects.
        """
        return self.list_jobs(queue=queue, status=JobStatus.DEAD_LETTER, limit=limit)

    def retry_dead_letter_job(self, job_id: int) -> Job:
        """Retry a dead-letter job by resetting it to pending status.

        Args:
            job_id: ID of the dead-letter job to retry.

        Returns:
            The updated Job object.

        Raises:
            JobNotFoundError: If the job does not exist or is not in dead-letter status.
        """
        conn = self._get_connection()
        try:
            cursor = conn.execute(
                "UPDATE sw_jobs SET status = 'pending', attempts = 0, "
                "started_at = NULL, scheduled_at = 0, error_message = NULL, traceback = NULL "
                "WHERE id = ? AND status = 'dead_letter'",
                (job_id,),
            )
            if cursor.rowcount == 0:
                raise JobNotFoundError(
                    f"Job {job_id} not found or not in dead-letter queue"
                )
            conn.commit()
            logger.info("Retrying dead-letter job %d", job_id)
            return self.get_job(job_id)
        except JobNotFoundError:
            raise
        except sqlite3.Error as e:
            raise QueueError(f"Failed to retry dead-letter job {job_id}: {e}") from e
        finally:
            conn.close()

    def delete_dead_letter_job(self, job_id: int) -> None:
        """Permanently delete a dead-letter job.

        Args:
            job_id: ID of the dead-letter job to delete.

        Raises:
            JobNotFoundError: If the job does not exist or is not in dead-letter status.
        """
        conn = self._get_connection()
        try:
            cursor = conn.execute(
                "DELETE FROM sw_jobs WHERE id = ? AND status = 'dead_letter'",
                (job_id,),
            )
            if cursor.rowcount == 0:
                raise JobNotFoundError(
                    f"Job {job_id} not found or not in dead-letter queue"
                )
            conn.commit()
            logger.info("Deleted dead-letter job %d", job_id)
        except JobNotFoundError:
            raise
        except sqlite3.Error as e:
            raise QueueError(f"Failed to delete dead-letter job {job_id}: {e}") from e
        finally:
            conn.close()

    # --- Statistics ---

    def get_queue_stats(self, queue_name: str) -> QueueStats:
        """Get statistics for a specific queue.

        Args:
            queue_name: Name of the queue.

        Returns:
            A QueueStats object with current statistics.
        """
        conn = self._get_connection()
        try:
            row = conn.execute(
                "SELECT "
                "COUNT(*), "
                "SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN status = 'running' THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN status = 'dead_letter' THEN 1 ELSE 0 END), "
                "AVG(CASE WHEN status = 'completed' AND completed_at IS NOT NULL AND started_at IS NOT NULL "
                "  THEN completed_at - started_at ELSE NULL END) "
                "FROM sw_jobs WHERE queue_name = ?",
                (queue_name,),
            ).fetchone()

            return QueueStats(
                queue_name=queue_name,
                total_jobs=row[0] or 0,
                pending_jobs=row[1] or 0,
                running_jobs=row[2] or 0,
                completed_jobs=row[3] or 0,
                failed_jobs=row[4] or 0,
                dead_letter_jobs=row[5] or 0,
                avg_processing_time=row[6] or 0.0,
            )
        except sqlite3.Error as e:
            raise QueueError(f"Failed to get stats for queue '{queue_name}': {e}") from e
        finally:
            conn.close()

    def get_all_stats(self) -> List[QueueStats]:
        """Get statistics for all queues.

        Returns:
            A list of QueueStats objects, one per queue.
        """
        queues = self.list_queues()
        return [self.get_queue_stats(q.name) for q in queues]

    # --- Internal Helpers ---

    def _find_by_unique_key(self, unique_key: str) -> Optional[Job]:
        """Find a pending job by its unique key.

        Args:
            unique_key: The unique key to search for.

        Returns:
            A Job object if found, None otherwise.
        """
        conn = self._get_connection()
        try:
            row = conn.execute(
                "SELECT id, queue_name, handler_name, payload, status, priority, "
                "attempts, max_retries, retry_delay, scheduled_at, started_at, "
                "completed_at, failed_at, error_message, traceback, result, "
                "created_at, timeout, chain_queue, chain_handler, chain_payload, "
                "unique_key, group_id "
                "FROM sw_jobs WHERE unique_key = ? AND status IN ('pending', 'running')",
                (unique_key,),
            ).fetchone()
            return Job.from_row(row) if row else None
        except sqlite3.Error as e:
            logger.error("Failed to find job by unique key: %s", e)
            return None
        finally:
            conn.close()

    @staticmethod
    def _get_order_clause(queue_type: QueueType) -> str:
        """Get the SQL ORDER BY clause for a queue type.

        Args:
            queue_type: The type of queue.

        Returns:
            An SQL ORDER BY clause string.
        """
        if queue_type == QueueType.LIFO:
            return "id DESC"
        elif queue_type == QueueType.FIFO:
            return "id ASC"
        else:  # PRIORITY
            return "priority DESC, id ASC"

    def purge_completed(self, queue: Optional[str] = None, older_than: Optional[float] = None) -> int:
        """Purge completed jobs from the database.

        Args:
            queue: Optional queue name to filter by.
            older_than: Optional Unix timestamp; only purge jobs completed before this time.

        Returns:
            The number of jobs purged.
        """
        conditions = ["status = 'completed'"]
        params: list = []

        if queue:
            conditions.append("queue_name = ?")
            params.append(queue)
        if older_than is not None:
            conditions.append("completed_at < ?")
            params.append(older_than)

        where_clause = " AND ".join(conditions)

        conn = self._get_connection()
        try:
            cursor = conn.execute(
                f"DELETE FROM sw_jobs WHERE {where_clause}",
                params,
            )
            count = cursor.rowcount
            conn.commit()
            logger.info("Purged %d completed jobs", count)
            return count
        except sqlite3.Error as e:
            raise QueueError(f"Failed to purge completed jobs: {e}") from e
        finally:
            conn.close()
