"""
Main SQLiteWorker engine class.

Provides the primary entry point for the SQLiteWorker background job
system. The engine coordinates all subsystems (queue, workers, cron,
pub/sub, locks, rate limiting, chaining, metrics) and exposes a
simple, unified API.
"""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
from typing import Any, Callable, Dict, List, Optional

from ..chain import ChainManager
from ..exceptions import EngineAlreadyStartedError, EngineNotStartedError
from ..metrics import MetricsCollector
from .cron import CronScheduler
from .locks import NamedLock, RateLimiter
from .models import (
    ChainRule,
    CronSchedule,
    Job,
    JobStatus,
    Lock,
    PubSubMessage,
    Queue,
    QueueStats,
)
from .notifier import Notifier
from .pubsub import PubSub
from .queue import JobQueue
from .worker import JobHandler, WorkerPool

logger = logging.getLogger(__name__)


class SQLiteWorker:
    """Main engine class for the SQLiteWorker background job system.

    Turns any SQLite database into a full-featured background job
    processing system. Provides durable work queues, pub/sub messaging,
    cron scheduling, distributed locking, rate limiting, and queue
    chaining -- all backed by a single .db file.

    Usage:
        from sqliteworker import SQLiteWorker

        worker = SQLiteWorker("jobs.db")
        worker.register_handler("send_email", send_email_func)
        worker.enqueue("send_email", payload={"to": "user@example.com"})
        worker.start_workers()

    Attributes:
        db_path: Path to the SQLite database file.
    """

    def __init__(
        self,
        db_path: str = "jobs.db",
        num_workers: int = 4,
        poll_interval: float = 1.0,
        cron_poll_interval: float = 10.0,
        notifier_poll_interval: float = 0.5,
        enable_cron: bool = True,
        enable_metrics: bool = True,
    ):
        """Initialize the SQLiteWorker engine.

        Args:
            db_path: Path to the SQLite database file.
            num_workers: Number of worker threads.
            poll_interval: Seconds between dequeue attempts when idle.
            cron_poll_interval: Seconds between cron schedule evaluations.
            notifier_poll_interval: Seconds between data_version polls.
            enable_cron: Whether to enable the cron scheduler.
            enable_metrics: Whether to enable Prometheus metrics collection.
        """
        self.db_path = db_path
        self.num_workers = num_workers
        self.poll_interval = poll_interval
        self.cron_poll_interval = cron_poll_interval
        self.notifier_poll_interval = notifier_poll_interval
        self.enable_cron = enable_cron
        self.enable_metrics = enable_metrics

        # Initialize subsystems
        self.queue = JobQueue(db_path)
        self.pubsub = PubSub(db_path)
        self.locks = NamedLock(db_path)
        self.rate_limiter = RateLimiter(db_path)
        self.cron = CronScheduler(db_path)
        self.notifier = Notifier(db_path, notifier_poll_interval)
        self.workers = WorkerPool(db_path, num_workers, poll_interval)
        self.chain = ChainManager(db_path)
        self.metrics = MetricsCollector() if enable_metrics else None

        # Internal state
        self._started = False
        self._cron_thread: Optional[threading.Thread] = None
        self._cron_stop = threading.Event()
        self._cleanup_thread: Optional[threading.Thread] = None
        self._cleanup_stop = threading.Event()

        # Wire up internal callbacks
        self._setup_internal_callbacks()

    def _setup_internal_callbacks(self) -> None:
        """Wire up internal callbacks between subsystems."""
        # Wire worker -> chain
        self.workers.set_job_queue(self.queue)
        self.workers.set_chain_callback(self._handle_chain)

        # Wire worker -> metrics
        if self.metrics:
            self.workers.set_on_job_complete(self._metric_job_complete)
            self.workers.set_on_job_failure(self._metric_job_failure)

    def _handle_chain(self, job: Job, result: Any) -> None:
        """Handle queue chaining after a successful job completion.

        Checks both per-job chain rules and global chain rules.

        Args:
            job: The completed job.
            result: The job's result.
        """
        # Per-job chain
        if job.chain_queue and job.chain_handler:
            payload = job.chain_payload or {}
            # Replace {result} placeholder with actual result
            payload_str = json.dumps(payload, default=str)
            payload_str = payload_str.replace("{result}", json.dumps(result, default=str))
            try:
                payload = json.loads(payload_str)
            except (json.JSONDecodeError, TypeError):
                payload = job.chain_payload or {}

            self.queue.enqueue(
                handler_name=job.chain_handler,
                payload=payload,
                queue=job.chain_queue,
            )
            logger.info(
                "Chained job %d -> queue='%s' handler='%s'",
                job.id,
                job.chain_queue,
                job.chain_handler,
            )

        # Global chain rules
        rules = self.chain.get_rules_for_queue(job.queue_name, job.handler_name)
        for rule in rules:
            payload = rule.dest_payload or {}
            payload_str = json.dumps(payload, default=str)
            payload_str = payload_str.replace("{result}", json.dumps(result, default=str))
            try:
                payload = json.loads(payload_str)
            except (json.JSONDecodeError, TypeError):
                payload = rule.dest_payload or {}

            self.queue.enqueue(
                handler_name=rule.dest_handler,
                payload=payload,
                queue=rule.dest_queue,
            )
            logger.info(
                "Chain rule %d: job %d -> queue='%s' handler='%s'",
                rule.id,
                job.id,
                rule.dest_queue,
                rule.dest_handler,
            )

    def _metric_job_complete(self, job: Job) -> None:
        """Record job completion in metrics.

        Args:
            job: The completed job.
        """
        if self.metrics:
            self.metrics.record_job_completed(job.queue_name, job.handler_name)
            if job.started_at and job.completed_at:
                elapsed = job.completed_at - job.started_at
                self.metrics.record_processing_time(job.queue_name, elapsed)

    def _metric_job_failure(self, job: Job, error: str, tb: Optional[str]) -> None:
        """Record job failure in metrics.

        Args:
            job: The failed job.
            error: Error message.
            tb: Traceback string.
        """
        if self.metrics:
            self.metrics.record_job_failed(job.queue_name, job.handler_name)

    # --- Schema Initialization ---

    def init(self) -> None:
        """Initialize all database schemas.

        Creates the necessary tables and indexes for all subsystems.
        This is called automatically by start_workers() if not called
        explicitly.
        """
        self.queue.init_schema()
        self.pubsub.init_schema()
        self.locks.init_schema()
        self.rate_limiter.init_schema()
        self.cron.init_schema()
        self.chain.init_schema()
        logger.info("SQLiteWorker initialized (db=%s)", self.db_path)

    # --- Handler Registration ---

    def register_handler(self, name: str, handler: Callable[[Dict[str, Any]], Any]) -> None:
        """Register a job handler function.

        Args:
            name: Unique name for the handler.
            handler: Callable that accepts a payload dict and returns a result.
        """
        self.workers.register_handler(name, handler)

    def unregister_handler(self, name: str) -> None:
        """Unregister a job handler function.

        Args:
            name: Name of the handler to unregister.
        """
        self.workers.unregister_handler(name)

    # --- Job Operations ---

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
            retry_delay: Delay between retries in seconds.
            timeout: Maximum execution time in seconds (0 = no timeout).
            unique_key: Optional unique key for deduplication.
            group_id: Optional group ID for grouping related jobs.
            chain_queue: Queue to chain to after successful completion.
            chain_handler: Handler for the chained job.
            chain_payload: Payload template for the chained job.

        Returns:
            The enqueued Job object.
        """
        job = self.queue.enqueue(
            handler_name=handler_name,
            payload=payload,
            queue=queue,
            priority=priority,
            delay=delay,
            max_retries=max_retries,
            retry_delay=retry_delay,
            timeout=timeout,
            unique_key=unique_key,
            group_id=group_id,
            chain_queue=chain_queue,
            chain_handler=chain_handler,
            chain_payload=chain_payload,
        )
        if self.metrics:
            self.metrics.record_job_enqueued(queue, handler_name)
        self.notifier.notify()
        return job

    # --- Queue Operations ---

    def create_queue(
        self,
        name: str,
        max_retries: int = 3,
        retry_delay: float = 5.0,
    ) -> Queue:
        """Create a new named queue.

        Args:
            name: Unique name for the queue.
            max_retries: Default maximum retries for jobs.
            retry_delay: Default retry delay in seconds.

        Returns:
            The created Queue object.
        """
        return self.queue.create_queue(name, max_retries=max_retries, retry_delay=retry_delay)

    def list_queues(self) -> List[Queue]:
        """List all registered queues.

        Returns:
            A list of Queue objects.
        """
        return self.queue.list_queues()

    def get_queue_stats(self, queue_name: str) -> QueueStats:
        """Get statistics for a specific queue.

        Args:
            queue_name: Name of the queue.

        Returns:
            A QueueStats object.
        """
        return self.queue.get_queue_stats(queue_name)

    def get_all_stats(self) -> List[QueueStats]:
        """Get statistics for all queues.

        Returns:
            A list of QueueStats objects.
        """
        return self.queue.get_all_stats()

    # --- Dead Letter Operations ---

    def list_dead_letter(self, queue: Optional[str] = None) -> List[Job]:
        """List dead-letter jobs.

        Args:
            queue: Optional queue name to filter by.

        Returns:
            A list of dead-letter Job objects.
        """
        return self.queue.list_dead_letter_jobs(queue=queue)

    def retry_dead_letter(self, job_id: int) -> Job:
        """Retry a dead-letter job.

        Args:
            job_id: ID of the dead-letter job to retry.

        Returns:
            The updated Job object.
        """
        return self.queue.retry_dead_letter_job(job_id)

    # --- Pub/Sub Operations ---

    def publish(
        self,
        topic: str,
        payload: Dict[str, Any],
        ttl: Optional[float] = None,
    ) -> int:
        """Publish a message to a pub/sub topic.

        Args:
            topic: Name of the topic.
            payload: Message payload.
            ttl: Optional time-to-live for ephemeral messages.

        Returns:
            The message ID.
        """
        msg_id = self.pubsub.publish(topic, payload, ttl=ttl)
        self.notifier.notify()
        return msg_id

    def subscribe(self, topic: str, consumer_name: str):
        """Subscribe a consumer to a topic.

        Args:
            topic: Name of the topic.
            consumer_name: Unique consumer name.

        Returns:
            A Consumer object.
        """
        return self.pubsub.subscribe(topic, consumer_name)

    def consume(
        self,
        topic: str,
        consumer_name: str,
        max_messages: int = 10,
    ) -> List[PubSubMessage]:
        """Consume messages from a topic.

        Args:
            topic: Name of the topic.
            consumer_name: Consumer name.
            max_messages: Maximum messages to return.

        Returns:
            A list of PubSubMessage objects.
        """
        return self.pubsub.consume(topic, consumer_name, max_messages)

    # --- Lock Operations ---

    def acquire_lock(
        self,
        name: str,
        owner: Optional[str] = None,
        ttl: float = 30.0,
        wait: float = 0.0,
    ) -> bool:
        """Acquire a named lock.

        Args:
            name: Lock name.
            owner: Owner identifier (auto-generated if None).
            ttl: Lock time-to-live in seconds.
            wait: Maximum wait time in seconds.

        Returns:
            True if the lock was acquired.
        """
        return self.locks.acquire(name, owner=owner, ttl=ttl, wait=wait)

    def release_lock(self, name: str, owner: Optional[str] = None) -> bool:
        """Release a named lock.

        Args:
            name: Lock name.
            owner: Owner identifier.

        Returns:
            True if the lock was released.
        """
        return self.locks.release(name, owner=owner)

    # --- Rate Limiting ---

    def check_rate_limit(self, key: str, tokens: float = 1.0) -> bool:
        """Check if rate limit tokens are available.

        Args:
            key: Rate limit key.
            tokens: Number of tokens to check.

        Returns:
            True if tokens are available.
        """
        return self.rate_limiter.check(key, tokens)

    def consume_rate_limit(self, key: str, tokens: float = 1.0) -> bool:
        """Consume rate limit tokens.

        Args:
            key: Rate limit key.
            tokens: Number of tokens to consume.

        Returns:
            True if tokens were consumed (not rate limited).
        """
        return self.rate_limiter.consume(key, tokens)

    # --- Cron Operations ---

    def add_cron(
        self,
        name: str,
        cron_expression: str,
        handler_name: str,
        payload: Optional[Dict[str, Any]] = None,
        queue_name: str = "default",
    ) -> CronSchedule:
        """Add a cron schedule.

        Args:
            name: Schedule name.
            cron_expression: Cron expression.
            handler_name: Handler to execute.
            payload: Handler payload.
            queue_name: Queue to enqueue into.

        Returns:
            The created CronSchedule object.
        """
        return self.cron.add_schedule(
            name=name,
            cron_expression=cron_expression,
            handler_name=handler_name,
            payload=payload,
            queue_name=queue_name,
        )

    def list_cron_schedules(self) -> List[CronSchedule]:
        """List all cron schedules.

        Returns:
            A list of CronSchedule objects.
        """
        return self.cron.list_schedules()

    # --- Chain Operations ---

    def add_chain_rule(
        self,
        source_queue: str,
        dest_queue: str,
        dest_handler: str,
        dest_payload: Optional[Dict[str, Any]] = None,
        filter_handler: Optional[str] = None,
    ) -> ChainRule:
        """Add a queue chain rule.

        Args:
            source_queue: Source queue to watch.
            dest_queue: Destination queue.
            dest_handler: Handler for the chained job.
            dest_payload: Payload template.
            filter_handler: Optional handler name filter.

        Returns:
            The created ChainRule object.
        """
        return self.chain.add_rule(
            source_queue=source_queue,
            dest_queue=dest_queue,
            dest_handler=dest_handler,
            dest_payload=dest_payload,
            filter_handler=filter_handler,
        )

    # --- Worker Lifecycle ---

    def start_workers(self, queues: Optional[List[str]] = None) -> None:
        """Start the worker pool and background services.

        Initializes the database schema if needed, starts worker threads,
        the cron scheduler, and the cleanup thread.

        Args:
            queues: List of queue names to process (defaults to all).

        Raises:
            EngineAlreadyStartedError: If the engine is already running.
        """
        if self._started:
            raise EngineAlreadyStartedError("SQLiteWorker is already running")

        # Initialize schema
        self.init()

        # Set queues
        if queues:
            self.workers.set_queues(queues)
        else:
            all_queues = self.queue.list_queues()
            if all_queues:
                self.workers.set_queues([q.name for q in all_queues])

        # Start notifier
        self.notifier.start()

        # Start workers
        self.workers.start()

        # Start cron scheduler thread
        if self.enable_cron:
            self._cron_stop.clear()
            self._cron_thread = threading.Thread(
                target=self._cron_loop,
                name="sqliteworker-cron",
                daemon=True,
            )
            self._cron_thread.start()

        # Start cleanup thread
        self._cleanup_stop.clear()
        self._cleanup_thread = threading.Thread(
            target=self._cleanup_loop,
            name="sqliteworker-cleanup",
            daemon=True,
        )
        self._cleanup_thread.start()

        self._started = True
        logger.info("SQLiteWorker started (db=%s, workers=%d)", self.db_path, self.num_workers)

    def stop_workers(self, wait: bool = True) -> None:
        """Stop the worker pool and background services.

        Args:
            wait: If True, block until all threads have stopped.
        """
        if not self._started:
            return

        self._started = False

        # Stop cron
        if self._cron_thread:
            self._cron_stop.set()
            self._cron_thread.join(timeout=5.0)
            self._cron_thread = None

        # Stop cleanup
        if self._cleanup_thread:
            self._cleanup_stop.set()
            self._cleanup_thread.join(timeout=5.0)
            self._cleanup_thread = None

        # Stop workers
        self.workers.stop(wait=wait)

        # Stop notifier
        self.notifier.stop()

        # Release cron leadership
        self.cron.release_leadership()

        logger.info("SQLiteWorker stopped")

    @property
    def is_running(self) -> bool:
        """Check whether the engine is running.

        Returns:
            True if the engine is running, False otherwise.
        """
        return self._started

    # --- Metrics ---

    def get_metrics(self) -> Optional[str]:
        """Get Prometheus-format metrics output.

        Returns:
            A string in Prometheus exposition format, or None if metrics
            are disabled.
        """
        if not self.metrics:
            return None

        # Update queue depth metrics
        try:
            for stats in self.queue.get_all_stats():
                self.metrics.set_queue_depth(
                    stats.queue_name,
                    stats.pending_jobs,
                    stats.running_jobs,
                    stats.dead_letter_jobs,
                )
        except Exception as e:
            logger.error("Failed to update queue depth metrics: %s", e)

        return self.metrics.render()

    # --- Internal Loops ---

    def _cron_loop(self) -> None:
        """Background loop for cron schedule evaluation.

        Periodically checks for due schedules, acquires leadership,
        and enqueues jobs for due schedules.
        """
        logger.debug("Cron loop started")
        while not self._cron_stop.is_set():
            try:
                # Try to become leader
                if not self.cron.is_leader:
                    self.cron.acquire_leadership(ttl=self.cron_poll_interval * 2)
                    if not self.cron.is_leader:
                        self._cron_stop.wait(self.cron_poll_interval)
                        continue

                # Renew leadership
                self.cron.renew_leadership(ttl=self.cron_poll_interval * 2)

                # Get due schedules
                due = self.cron.get_due_schedules()
                for schedule in due:
                    try:
                        self.queue.enqueue(
                            handler_name=schedule.handler_name,
                            payload=schedule.payload,
                            queue=schedule.queue_name,
                        )
                        self.cron.mark_schedule_executed(schedule.id)
                        logger.info(
                            "Cron job enqueued: schedule='%s' handler='%s'",
                            schedule.name,
                            schedule.handler_name,
                        )
                    except Exception as e:
                        logger.error(
                            "Failed to enqueue cron job for schedule '%s': %s",
                            schedule.name,
                            e,
                            exc_info=True,
                        )

            except Exception as e:
                logger.error("Cron loop error: %s", e, exc_info=True)

            self._cron_stop.wait(self.cron_poll_interval)

        logger.debug("Cron loop exited")

    def _cleanup_loop(self) -> None:
        """Background loop for periodic cleanup tasks.

        Cleans up expired pub/sub messages, expired locks, and
        completed jobs older than 24 hours.
        """
        logger.debug("Cleanup loop started")
        while not self._cleanup_stop.is_set():
            try:
                # Cleanup expired pubsub messages
                self.pubsub.purge_expired()

                # Cleanup expired locks
                self.locks.cleanup_expired()

                # Purge old completed jobs (older than 24 hours)
                cutoff = time.time() - 86400
                self.queue.purge_completed(older_than=cutoff)

            except Exception as e:
                logger.error("Cleanup loop error: %s", e, exc_info=True)

            # Run cleanup every 60 seconds
            self._cleanup_stop.wait(60.0)

        logger.debug("Cleanup loop exited")

    # --- Context Manager ---

    def __enter__(self) -> "SQLiteWorker":
        """Enter the context manager.

        Calls init() to initialize the database schema.

        Returns:
            self
        """
        self.init()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """Exit the context manager.

        Stops all workers and background services.
        """
        self.stop_workers()
