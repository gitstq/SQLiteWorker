"""
Worker pool and job execution for SQLiteWorker.

Manages a pool of worker threads that dequeue and execute jobs from
the job queue. Workers are registered by handler name and looked up
at execution time. Supports job timeouts, result capture, and automatic
queue chaining on successful completion.
"""

from __future__ import annotations

import logging
import signal
import sqlite3
import threading
import time
import traceback
from typing import Any, Callable, Dict, List, Optional

from ..exceptions import JobExecutionError, WorkerNotRegisteredError
from .models import Job, JobStatus

logger = logging.getLogger(__name__)

# Type alias for job handler functions
JobHandler = Callable[[Dict[str, Any]], Any]


class WorkerPool:
    """Thread-based worker pool for processing background jobs.

    Manages a configurable number of worker threads that continuously
    dequeue jobs from specified queues and execute their handlers.
    Workers handle errors gracefully, support retries, and can be
    started and stopped dynamically.

    Attributes:
        db_path: Path to the SQLite database file.
        num_workers: Number of worker threads.
        poll_interval: Seconds between dequeue attempts when queue is empty.
    """

    def __init__(
        self,
        db_path: str,
        num_workers: int = 4,
        poll_interval: float = 1.0,
    ):
        """Initialize the WorkerPool.

        Args:
            db_path: Path to the SQLite database file.
            num_workers: Number of worker threads to spawn.
            poll_interval: Seconds between dequeue attempts when idle.
        """
        self.db_path = db_path
        self.num_workers = num_workers
        self.poll_interval = poll_interval
        self._handlers: Dict[str, JobHandler] = {}
        self._handler_lock = threading.Lock()
        self._threads: List[threading.Thread] = []
        self._stop_event = threading.Event()
        self._running = False
        self._queues: List[str] = ["default"]
        self._job_queue = None  # Set by engine during startup
        self._chain_callback: Optional[Callable[[Job, Any], None]] = None
        self._on_job_complete: Optional[Callable[[Job], None]] = None
        self._on_job_failure: Optional[Callable[[Job, str, Optional[str]], None]] = None

    def register_handler(self, name: str, handler: JobHandler) -> None:
        """Register a job handler function.

        Args:
            name: Unique name for the handler (used in job.handler_name).
            handler: Callable that accepts a payload dict and returns a result.
        """
        with self._handler_lock:
            self._handlers[name] = handler
        logger.info("Registered job handler: %s", name)

    def unregister_handler(self, name: str) -> None:
        """Unregister a job handler function.

        Args:
            name: Name of the handler to unregister.
        """
        with self._handler_lock:
            self._handlers.pop(name, None)
        logger.info("Unregistered job handler: %s", name)

    def get_handler(self, name: str) -> Optional[JobHandler]:
        """Get a registered handler by name.

        Args:
            name: Name of the handler.

        Returns:
            The handler callable, or None if not registered.
        """
        with self._handler_lock:
            return self._handlers.get(name)

    def list_handlers(self) -> List[str]:
        """List all registered handler names.

        Returns:
            A list of handler name strings.
        """
        with self._handler_lock:
            return list(self._handlers.keys())

    def set_queues(self, queues: List[str]) -> None:
        """Set the queues that workers will process.

        Args:
            queues: List of queue names to process.
        """
        self._queues = queues
        logger.info("Worker queues set to: %s", queues)

    def set_job_queue(self, job_queue) -> None:
        """Set the JobQueue instance used for dequeue operations.

        This is called by the engine during startup to wire components together.

        Args:
            job_queue: The JobQueue instance.
        """
        self._job_queue = job_queue

    def set_chain_callback(self, callback: Callable[[Job, Any], None]) -> None:
        """Set the callback for queue chaining.

        Called after a job completes successfully if it has chain rules.

        Args:
            callback: Callback accepting (Job, result) arguments.
        """
        self._chain_callback = callback

    def set_on_job_complete(self, callback: Callable[[Job], None]) -> None:
        """Set a callback invoked after a job completes successfully.

        Args:
            callback: Callback accepting a Job argument.
        """
        self._on_job_complete = callback

    def set_on_job_failure(self, callback: Callable[[Job, str, Optional[str]], None]) -> None:
        """Set a callback invoked after a job fails.

        Args:
            callback: Callback accepting (Job, error_message, traceback) arguments.
        """
        self._on_job_failure = callback

    def start(self) -> None:
        """Start the worker pool.

        Spawns worker threads that continuously dequeue and process jobs.

        Raises:
            RuntimeError: If the pool is already running.
        """
        if self._running:
            raise RuntimeError("Worker pool is already running")

        if not self._queues:
            logger.warning("No queues configured for workers")
            return

        self._stop_event.clear()
        self._running = True

        for i in range(self.num_workers):
            thread = threading.Thread(
                target=self._worker_loop,
                name=f"sqliteworker-worker-{i}",
                daemon=True,
            )
            thread.start()
            self._threads.append(thread)

        logger.info(
            "Worker pool started: %d workers, queues=%s",
            self.num_workers,
            self._queues,
        )

    def stop(self, wait: bool = True, timeout: float = 5.0) -> None:
        """Stop the worker pool.

        Signals all workers to stop and optionally waits for them to finish.

        Args:
            wait: If True, block until all workers have terminated.
            timeout: Maximum time to wait for workers to stop.
        """
        if not self._running:
            return

        self._stop_event.set()
        self._running = False

        if wait:
            for thread in self._threads:
                thread.join(timeout=timeout)

            # Check for stuck threads
            alive = [t for t in self._threads if t.is_alive()]
            if alive:
                logger.warning(
                    "%d worker thread(s) did not stop within %.1fs",
                    len(alive),
                    timeout,
                )

        self._threads.clear()
        logger.info("Worker pool stopped")

    @property
    def is_running(self) -> bool:
        """Check whether the worker pool is running.

        Returns:
            True if the pool is running, False otherwise.
        """
        return self._running

    @property
    def active_thread_count(self) -> int:
        """Get the number of currently alive worker threads.

        Returns:
            The count of alive worker threads.
        """
        return sum(1 for t in self._threads if t.is_alive())

    def _worker_loop(self) -> None:
        """Main loop for a worker thread.

        Continuously dequeues jobs from configured queues and executes
        their handlers. Handles errors, retries, and timeouts.
        """
        thread_name = threading.current_thread().name
        logger.debug("%s started", thread_name)

        while not self._stop_event.is_set():
            job = None
            try:
                # Try to dequeue from each queue
                for queue_name in self._queues:
                    if self._stop_event.is_set():
                        break

                    jobs = self._job_queue.dequeue(queue_name, limit=1)
                    if jobs:
                        job = jobs[0]
                        break

                if job is None:
                    # No jobs available -- wait and try again
                    self._stop_event.wait(self.poll_interval)
                    continue

                # Execute the job
                self._execute_job(job)

            except Exception as e:
                logger.error(
                    "%s unhandled error: %s",
                    thread_name,
                    e,
                    exc_info=True,
                )

        logger.debug("%s exited", thread_name)

    def _execute_job(self, job: Job) -> None:
        """Execute a single job.

        Looks up the handler, calls it with the job payload, and handles
        the result or error. Supports timeouts and queue chaining.

        Args:
            job: The Job object to execute.
        """
        handler = self.get_handler(job.handler_name)
        if handler is None:
            error_msg = f"No handler registered for '{job.handler_name}'"
            logger.error("Job %d: %s", job.id, error_msg)
            if self._job_queue:
                try:
                    self._job_queue.fail_job(job.id, error_msg)
                except Exception as e:
                    logger.error("Failed to mark job %d as failed: %s", job.id, e)
            if self._on_job_failure:
                try:
                    self._on_job_failure(job, error_msg, None)
                except Exception:
                    pass
            return

        logger.info(
            "Executing job %d: handler=%s queue=%s attempt=%d/%d",
            job.id,
            job.handler_name,
            job.queue_name,
            job.attempts + 1,
            job.max_retries,
        )

        start_time = time.time()
        result = None
        error_message = None
        tb = None

        try:
            # Execute with optional timeout
            if job.timeout > 0:
                result = self._execute_with_timeout(handler, job.payload, job.timeout)
            else:
                result = handler(job.payload)

            elapsed = time.time() - start_time
            logger.info(
                "Job %d completed in %.3fs: handler=%s",
                job.id,
                elapsed,
                job.handler_name,
            )

            # Mark as completed
            if self._job_queue:
                completed_job = self._job_queue.complete_job(job.id, result)

                # Handle queue chaining
                if self._chain_callback and (
                    job.chain_queue or job.chain_handler
                ):
                    try:
                        self._chain_callback(completed_job, result)
                    except Exception as chain_err:
                        logger.error(
                            "Chain error for job %d: %s",
                            job.id,
                            chain_err,
                            exc_info=True,
                        )

            if self._on_job_complete:
                try:
                    self._on_job_complete(job)
                except Exception:
                    pass

        except Exception as e:
            elapsed = time.time() - start_time
            error_message = str(e)
            tb = traceback.format_exc()

            logger.error(
                "Job %d failed after %.3fs: handler=%s error=%s",
                job.id,
                elapsed,
                job.handler_name,
                error_message,
            )

            if self._job_queue:
                try:
                    self._job_queue.fail_job(job.id, error_message, tb)
                except Exception as fail_err:
                    logger.error(
                        "Failed to mark job %d as failed: %s",
                        job.id,
                        fail_err,
                    )

            if self._on_job_failure:
                try:
                    self._on_job_failure(job, error_message, tb)
                except Exception:
                    pass

    @staticmethod
    def _execute_with_timeout(
        handler: JobHandler,
        payload: Dict[str, Any],
        timeout: float,
    ) -> Any:
        """Execute a handler with a timeout.

        Uses a separate thread to enforce the timeout. If the handler
        does not complete within the timeout, a TimeoutError is raised.

        Args:
            handler: The handler callable.
            payload: The job payload.
            timeout: Maximum execution time in seconds.

        Returns:
            The handler's return value.

        Raises:
            TimeoutError: If the handler exceeds the timeout.
        """
        result_holder: list = []
        exception_holder: list = []

        def target():
            try:
                result_holder.append(handler(payload))
            except Exception as e:
                exception_holder.append(e)

        thread = threading.Thread(target=target, daemon=True)
        thread.start()
        thread.join(timeout=timeout)

        if thread.is_alive():
            raise TimeoutError(
                f"Job handler exceeded timeout of {timeout}s"
            )

        if exception_holder:
            raise exception_holder[0]

        return result_holder[0] if result_holder else None
