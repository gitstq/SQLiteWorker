"""
Data models for SQLiteWorker.

Defines the core data structures used throughout the library, including
Job, Queue, CronSchedule, PubSubMessage, Lock, and ChainRule. These models
use Python dataclasses for clean, typed representations of database rows.
"""

from __future__ import annotations

import json
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional


class JobStatus(str, Enum):
    """Enumeration of possible job statuses."""

    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    RETRYING = "retrying"
    DEAD_LETTER = "dead_letter"
    CANCELLED = "cancelled"


class QueueType(str, Enum):
    """Enumeration of queue types."""

    FIFO = "fifo"
    LIFO = "lifo"
    PRIORITY = "priority"


@dataclass
class Job:
    """Represents a background job in the queue.

    Attributes:
        id: Unique integer identifier for the job (auto-generated).
        queue_name: Name of the queue this job belongs to.
        handler_name: Name of the handler function to execute.
        payload: JSON-serializable payload data for the handler.
        status: Current status of the job.
        priority: Job priority (higher values = higher priority, default 0).
        attempts: Number of times the job has been attempted.
        max_retries: Maximum number of retry attempts allowed.
        retry_delay: Delay in seconds between retry attempts.
        scheduled_at: Earliest time the job should be processed (Unix timestamp).
        started_at: Time when the job started processing (Unix timestamp).
        completed_at: Time when the job completed (Unix timestamp).
        failed_at: Time when the job failed (Unix timestamp).
        error_message: Last error message if the job failed.
        traceback: Last exception traceback if the job failed.
        result: JSON-serializable result from the handler.
        created_at: Time when the job was created (Unix timestamp).
        timeout: Maximum execution time in seconds (0 = no timeout).
        chain_queue: Name of the queue to chain to after successful completion.
        chain_handler: Name of the handler to enqueue after successful completion.
        chain_payload: Payload template for the chained job (supports {result} placeholder).
        unique_key: Optional unique key for deduplication.
        group_id: Optional group ID for grouping related jobs.
    """

    id: Optional[int] = None
    queue_name: str = "default"
    handler_name: str = ""
    payload: Dict[str, Any] = field(default_factory=dict)
    status: JobStatus = JobStatus.PENDING
    priority: int = 0
    attempts: int = 0
    max_retries: int = 3
    retry_delay: float = 5.0
    scheduled_at: float = 0.0
    started_at: Optional[float] = None
    completed_at: Optional[float] = None
    failed_at: Optional[float] = None
    error_message: Optional[str] = None
    traceback: Optional[str] = None
    result: Optional[Any] = None
    created_at: float = field(default_factory=time.time)
    timeout: int = 0
    chain_queue: Optional[str] = None
    chain_handler: Optional[str] = None
    chain_payload: Optional[Dict[str, Any]] = None
    unique_key: Optional[str] = None
    group_id: Optional[str] = None

    @property
    def payload_json(self) -> str:
        """Return the payload as a JSON string."""
        return json.dumps(self.payload, default=str)

    @property
    def result_json(self) -> str:
        """Return the result as a JSON string."""
        if self.result is None:
            return "null"
        return json.dumps(self.result, default=str)

    @classmethod
    def from_row(cls, row: tuple) -> "Job":
        """Create a Job instance from a database row tuple.

        Args:
            row: A tuple containing job fields in column order.

        Returns:
            A Job instance populated from the row data.
        """
        return cls(
            id=row[0],
            queue_name=row[1],
            handler_name=row[2],
            payload=json.loads(row[3]) if row[3] else {},
            status=JobStatus(row[4]),
            priority=row[5],
            attempts=row[6],
            max_retries=row[7],
            retry_delay=row[8],
            scheduled_at=row[9],
            started_at=row[10],
            completed_at=row[11],
            failed_at=row[12],
            error_message=row[13],
            traceback=row[14],
            result=json.loads(row[15]) if row[15] else None,
            created_at=row[16],
            timeout=row[17],
            chain_queue=row[18],
            chain_handler=row[19],
            chain_payload=json.loads(row[20]) if row[20] else None,
            unique_key=row[21],
            group_id=row[22],
        )

    def to_dict(self) -> Dict[str, Any]:
        """Convert the job to a dictionary representation.

        Returns:
            A dictionary containing all job fields.
        """
        return {
            "id": self.id,
            "queue_name": self.queue_name,
            "handler_name": self.handler_name,
            "payload": self.payload,
            "status": self.status.value,
            "priority": self.priority,
            "attempts": self.attempts,
            "max_retries": self.max_retries,
            "retry_delay": self.retry_delay,
            "scheduled_at": self.scheduled_at,
            "started_at": self.started_at,
            "completed_at": self.completed_at,
            "failed_at": self.failed_at,
            "error_message": self.error_message,
            "traceback": self.traceback,
            "result": self.result,
            "created_at": self.created_at,
            "timeout": self.timeout,
            "chain_queue": self.chain_queue,
            "chain_handler": self.chain_handler,
            "chain_payload": self.chain_payload,
            "unique_key": self.unique_key,
            "group_id": self.group_id,
        }


@dataclass
class Queue:
    """Represents a named job queue.

    Attributes:
        name: Unique name of the queue.
        queue_type: Type of queue (FIFO, LIFO, or PRIORITY).
        max_retries: Default maximum retries for jobs in this queue.
        retry_delay: Default retry delay in seconds for jobs in this queue.
        created_at: Time when the queue was created (Unix timestamp).
    """

    name: str = "default"
    queue_type: QueueType = QueueType.PRIORITY
    max_retries: int = 3
    retry_delay: float = 5.0
    created_at: float = field(default_factory=time.time)

    @classmethod
    def from_row(cls, row: tuple) -> "Queue":
        """Create a Queue instance from a database row tuple.

        Args:
            row: A tuple containing queue fields in column order.

        Returns:
            A Queue instance populated from the row data.
        """
        return cls(
            name=row[0],
            queue_type=QueueType(row[1]),
            max_retries=row[2],
            retry_delay=row[3],
            created_at=row[4],
        )

    def to_dict(self) -> Dict[str, Any]:
        """Convert the queue to a dictionary representation.

        Returns:
            A dictionary containing all queue fields.
        """
        return {
            "name": self.name,
            "queue_type": self.queue_type.value,
            "max_retries": self.max_retries,
            "retry_delay": self.retry_delay,
            "created_at": self.created_at,
        }


@dataclass
class CronSchedule:
    """Represents a cron-based periodic job schedule.

    Attributes:
        id: Unique integer identifier (auto-generated).
        name: Human-readable name for the schedule.
        cron_expression: Cron expression defining the schedule (e.g., '*/5 * * * *').
        handler_name: Name of the handler function to execute.
        payload: JSON-serializable payload data for the handler.
        queue_name: Name of the queue to enqueue the job into.
        enabled: Whether the schedule is currently active.
        last_run_at: Timestamp of the last execution (Unix timestamp).
        next_run_at: Timestamp of the next scheduled execution (Unix timestamp).
        created_at: Time when the schedule was created (Unix timestamp).
    """

    id: Optional[int] = None
    name: str = ""
    cron_expression: str = ""
    handler_name: str = ""
    payload: Dict[str, Any] = field(default_factory=dict)
    queue_name: str = "default"
    enabled: bool = True
    last_run_at: Optional[float] = None
    next_run_at: Optional[float] = None
    created_at: float = field(default_factory=time.time)

    @classmethod
    def from_row(cls, row: tuple) -> "CronSchedule":
        """Create a CronSchedule instance from a database row tuple.

        Args:
            row: A tuple containing schedule fields in column order.

        Returns:
            A CronSchedule instance populated from the row data.
        """
        return cls(
            id=row[0],
            name=row[1],
            cron_expression=row[2],
            handler_name=row[3],
            payload=json.loads(row[4]) if row[4] else {},
            queue_name=row[5],
            enabled=bool(row[6]),
            last_run_at=row[7],
            next_run_at=row[8],
            created_at=row[9],
        )

    def to_dict(self) -> Dict[str, Any]:
        """Convert the cron schedule to a dictionary representation.

        Returns:
            A dictionary containing all schedule fields.
        """
        return {
            "id": self.id,
            "name": self.name,
            "cron_expression": self.cron_expression,
            "handler_name": self.handler_name,
            "payload": self.payload,
            "queue_name": self.queue_name,
            "enabled": self.enabled,
            "last_run_at": self.last_run_at,
            "next_run_at": self.next_run_at,
            "created_at": self.created_at,
        }


@dataclass
class PubSubMessage:
    """Represents a message in the pub/sub system.

    Attributes:
        id: Unique integer identifier (auto-generated).
        topic: Name of the topic this message belongs to.
        payload: JSON-serializable message payload.
        created_at: Time when the message was published (Unix timestamp).
        expires_at: Optional expiration time for ephemeral messages (Unix timestamp).
    """

    id: Optional[int] = None
    topic: str = ""
    payload: Dict[str, Any] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)
    expires_at: Optional[float] = None

    @classmethod
    def from_row(cls, row: tuple) -> "PubSubMessage":
        """Create a PubSubMessage instance from a database row tuple.

        Args:
            row: A tuple containing message fields in column order.

        Returns:
            A PubSubMessage instance populated from the row data.
        """
        return cls(
            id=row[0],
            topic=row[1],
            payload=json.loads(row[2]) if row[2] else {},
            created_at=row[3],
            expires_at=row[4],
        )

    def to_dict(self) -> Dict[str, Any]:
        """Convert the message to a dictionary representation.

        Returns:
            A dictionary containing all message fields.
        """
        return {
            "id": self.id,
            "topic": self.topic,
            "payload": self.payload,
            "created_at": self.created_at,
            "expires_at": self.expires_at,
        }


@dataclass
class Consumer:
    """Represents a consumer subscription in the pub/sub system.

    Attributes:
        id: Unique integer identifier (auto-generated).
        consumer_name: Unique name identifying this consumer.
        topic: Name of the subscribed topic.
        offset: Current read offset for durable consumers.
        created_at: Time when the consumer was created (Unix timestamp).
    """

    id: Optional[int] = None
    consumer_name: str = ""
    topic: str = ""
    offset: int = 0
    created_at: float = field(default_factory=time.time)

    @classmethod
    def from_row(cls, row: tuple) -> "Consumer":
        """Create a Consumer instance from a database row tuple.

        Args:
            row: A tuple containing consumer fields in column order.

        Returns:
            A Consumer instance populated from the row data.
        """
        return cls(
            id=row[0],
            consumer_name=row[1],
            topic=row[2],
            offset=row[3],
            created_at=row[4],
        )

    def to_dict(self) -> Dict[str, Any]:
        """Convert the consumer to a dictionary representation.

        Returns:
            A dictionary containing all consumer fields.
        """
        return {
            "id": self.id,
            "consumer_name": self.consumer_name,
            "topic": self.topic,
            "offset": self.offset,
            "created_at": self.created_at,
        }


@dataclass
class Lock:
    """Represents a named distributed lock.

    Attributes:
        name: Unique name of the lock.
        owner: Identifier of the current lock holder.
        acquired_at: Time when the lock was acquired (Unix timestamp).
        expires_at: Expiration time for the lock (Unix timestamp).
    """

    name: str = ""
    owner: str = ""
    acquired_at: float = 0.0
    expires_at: float = 0.0

    @classmethod
    def from_row(cls, row: tuple) -> "Lock":
        """Create a Lock instance from a database row tuple.

        Args:
            row: A tuple containing lock fields in column order.

        Returns:
            A Lock instance populated from the row data.
        """
        return cls(
            name=row[0],
            owner=row[1],
            acquired_at=row[2],
            expires_at=row[3],
        )

    @property
    def is_expired(self) -> bool:
        """Check whether the lock has expired.

        Returns:
            True if the lock has expired, False otherwise.
        """
        return time.time() > self.expires_at

    def to_dict(self) -> Dict[str, Any]:
        """Convert the lock to a dictionary representation.

        Returns:
            A dictionary containing all lock fields.
        """
        return {
            "name": self.name,
            "owner": self.owner,
            "acquired_at": self.acquired_at,
            "expires_at": self.expires_at,
            "is_expired": self.is_expired,
        }


@dataclass
class ChainRule:
    """Represents a queue chaining rule.

    Defines a rule that when a job completes successfully in a source queue,
    a new job is automatically enqueued into a destination queue.

    Attributes:
        id: Unique integer identifier (auto-generated).
        source_queue: Name of the source queue to watch.
        dest_queue: Name of the destination queue to enqueue into.
        dest_handler: Name of the handler for the chained job.
        dest_payload: Payload template for the chained job (supports {result} placeholder).
        filter_handler: Optional handler name filter (only chain if handler matches).
        created_at: Time when the rule was created (Unix timestamp).
    """

    id: Optional[int] = None
    source_queue: str = ""
    dest_queue: str = ""
    dest_handler: str = ""
    dest_payload: Dict[str, Any] = field(default_factory=dict)
    filter_handler: Optional[str] = None
    created_at: float = field(default_factory=time.time)

    @classmethod
    def from_row(cls, row: tuple) -> "ChainRule":
        """Create a ChainRule instance from a database row tuple.

        Args:
            row: A tuple containing chain rule fields in column order.

        Returns:
            A ChainRule instance populated from the row data.
        """
        return cls(
            id=row[0],
            source_queue=row[1],
            dest_queue=row[2],
            dest_handler=row[3],
            dest_payload=json.loads(row[4]) if row[4] else {},
            filter_handler=row[5],
            created_at=row[6],
        )

    def to_dict(self) -> Dict[str, Any]:
        """Convert the chain rule to a dictionary representation.

        Returns:
            A dictionary containing all chain rule fields.
        """
        return {
            "id": self.id,
            "source_queue": self.source_queue,
            "dest_queue": self.dest_queue,
            "dest_handler": self.dest_handler,
            "dest_payload": self.dest_payload,
            "filter_handler": self.filter_handler,
            "created_at": self.created_at,
        }


@dataclass
class QueueStats:
    """Statistics snapshot for a queue.

    Attributes:
        queue_name: Name of the queue.
        total_jobs: Total number of jobs ever enqueued.
        pending_jobs: Number of jobs currently pending.
        running_jobs: Number of jobs currently running.
        completed_jobs: Number of successfully completed jobs.
        failed_jobs: Number of failed jobs.
        dead_letter_jobs: Number of jobs in the dead letter queue.
        avg_processing_time: Average processing time in seconds for completed jobs.
    """

    queue_name: str = ""
    total_jobs: int = 0
    pending_jobs: int = 0
    running_jobs: int = 0
    completed_jobs: int = 0
    failed_jobs: int = 0
    dead_letter_jobs: int = 0
    avg_processing_time: float = 0.0

    def to_dict(self) -> Dict[str, Any]:
        """Convert the stats to a dictionary representation.

        Returns:
            A dictionary containing all stats fields.
        """
        return {
            "queue_name": self.queue_name,
            "total_jobs": self.total_jobs,
            "pending_jobs": self.pending_jobs,
            "running_jobs": self.running_jobs,
            "completed_jobs": self.completed_jobs,
            "failed_jobs": self.failed_jobs,
            "dead_letter_jobs": self.dead_letter_jobs,
            "avg_processing_time": self.avg_processing_time,
        }
