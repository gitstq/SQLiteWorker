"""
SQLiteWorker - A lightweight SQLite-native background job engine.

Turns any SQLite database into a full-featured background job processing
system. No Redis, no Celery, no message broker needed. Everything runs
inside your existing .db file.

Usage:
    from sqliteworker import SQLiteWorker

    worker = SQLiteWorker("jobs.db")
    worker.register_handler("send_email", send_email_func)
    worker.enqueue("send_email", payload={"to": "user@example.com"})
    worker.start_workers()
"""

from sqliteworker.core.engine import SQLiteWorker
from sqliteworker.core.models import (
    ChainRule,
    Consumer,
    CronSchedule,
    Job,
    JobStatus,
    Lock,
    PubSubMessage,
    Queue,
    QueueStats,
    QueueType,
)
from sqliteworker.decorators import (
    clear_registries,
    get_registered_jobs,
    get_registered_schedules,
    job,
    load_registered_jobs,
    load_registered_schedules,
    scheduled,
)
from sqliteworker.exceptions import (
    ChainError,
    ConsumerNotFoundError,
    CronError,
    CronScheduleNotFoundError,
    EngineAlreadyStartedError,
    EngineError,
    EngineNotStartedError,
    InvalidCronExpressionError,
    JobError,
    JobExecutionError,
    JobNotFoundError,
    LockAcquisitionError,
    LockError,
    LockNotHeldError,
    MaxRetriesExceededError,
    PubSubError,
    QueueAlreadyExistsError,
    QueueError,
    QueueNotFoundError,
    RateLimitError,
    SQLiteWorkerError,
    SubscriptionError,
    TopicNotFoundError,
    WorkerError,
    WorkerNotRegisteredError,
)
from sqliteworker.metrics import MetricsCollector

__version__ = "1.0.0"
__all__ = [
    # Main engine
    "SQLiteWorker",
    # Models
    "Job",
    "JobStatus",
    "Queue",
    "QueueType",
    "QueueStats",
    "CronSchedule",
    "PubSubMessage",
    "Consumer",
    "Lock",
    "ChainRule",
    # Decorators
    "job",
    "scheduled",
    "load_registered_jobs",
    "load_registered_schedules",
    "get_registered_jobs",
    "get_registered_schedules",
    "clear_registries",
    # Metrics
    "MetricsCollector",
    # Exceptions
    "SQLiteWorkerError",
    "QueueError",
    "QueueNotFoundError",
    "QueueAlreadyExistsError",
    "JobError",
    "JobNotFoundError",
    "JobExecutionError",
    "MaxRetriesExceededError",
    "PubSubError",
    "TopicNotFoundError",
    "ConsumerNotFoundError",
    "SubscriptionError",
    "CronError",
    "CronScheduleNotFoundError",
    "InvalidCronExpressionError",
    "LockError",
    "LockAcquisitionError",
    "LockNotHeldError",
    "RateLimitError",
    "ChainError",
    "WorkerError",
    "WorkerNotRegisteredError",
    "EngineError",
    "EngineNotStartedError",
    "EngineAlreadyStartedError",
]
