"""
Custom exceptions for SQLiteWorker.

Provides a hierarchy of exception classes for handling errors across
the job queue, pub/sub, cron scheduling, locking, and worker subsystems.
"""


class SQLiteWorkerError(Exception):
    """Base exception for all SQLiteWorker errors."""

    pass


class QueueError(SQLiteWorkerError):
    """Raised when a queue operation fails."""

    pass


class QueueNotFoundError(QueueError):
    """Raised when a specified queue does not exist."""

    pass


class QueueAlreadyExistsError(QueueError):
    """Raised when attempting to create a queue that already exists."""

    pass


class JobError(SQLiteWorkerError):
    """Raised when a job operation fails."""

    pass


class JobNotFoundError(JobError):
    """Raised when a specified job does not exist."""

    pass


class JobExecutionError(JobError):
    """Raised when a job handler raises an exception during execution.

    Attributes:
        job_id: The ID of the job that failed.
        handler_name: The name of the handler that raised the exception.
        original_exception: The original exception raised by the handler.
    """

    def __init__(self, message, job_id=None, handler_name=None, original_exception=None):
        super().__init__(message)
        self.job_id = job_id
        self.handler_name = handler_name
        self.original_exception = original_exception


class MaxRetriesExceededError(JobError):
    """Raised when a job has exceeded its maximum retry count.

    Attributes:
        job_id: The ID of the job that exceeded retries.
        attempts: The number of retry attempts made.
    """

    def __init__(self, message, job_id=None, attempts=None):
        super().__init__(message)
        self.job_id = job_id
        self.attempts = attempts


class PubSubError(SQLiteWorkerError):
    """Raised when a pub/sub operation fails."""

    pass


class TopicNotFoundError(PubSubError):
    """Raised when a specified topic does not exist."""

    pass


class ConsumerNotFoundError(PubSubError):
    """Raised when a specified consumer does not exist."""

    pass


class SubscriptionError(PubSubError):
    """Raised when a subscription operation fails."""

    pass


class CronError(SQLiteWorkerError):
    """Raised when a cron scheduling operation fails."""

    pass


class CronScheduleNotFoundError(CronError):
    """Raised when a specified cron schedule does not exist."""

    pass


class InvalidCronExpressionError(CronError):
    """Raised when a cron expression is syntactically invalid."""

    pass


class LockError(SQLiteWorkerError):
    """Raised when a lock operation fails."""

    pass


class LockAcquisitionError(LockError):
    """Raised when a lock cannot be acquired."""

    pass


class LockNotHeldError(LockError):
    """Raised when attempting to release a lock that is not held."""

    pass


class RateLimitError(SQLiteWorkerError):
    """Raised when a rate limit is exceeded."""

    pass


class ChainError(SQLiteWorkerError):
    """Raised when a queue chaining operation fails."""

    pass


class WorkerError(SQLiteWorkerError):
    """Raised when a worker pool operation fails."""

    pass


class WorkerNotRegisteredError(WorkerError):
    """Raised when attempting to process a job with no registered handler.

    Attributes:
        handler_name: The name of the unregistered handler.
    """

    def __init__(self, message, handler_name=None):
        super().__init__(message)
        self.handler_name = handler_name


class EngineError(SQLiteWorkerError):
    """Raised when the SQLiteWorker engine encounters an error."""

    pass


class EngineNotStartedError(EngineError):
    """Raised when attempting to use the engine before it has been started."""

    pass


class EngineAlreadyStartedError(EngineError):
    """Raised when attempting to start an already-running engine."""

    pass
