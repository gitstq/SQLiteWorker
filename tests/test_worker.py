"""
Tests for the worker pool and job execution.
"""

import os
import tempfile
import time
import threading
import pytest

from sqliteworker.core.worker import WorkerPool
from sqliteworker.core.queue import JobQueue


@pytest.fixture
def db_path():
    """Create a temporary database file for testing."""
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    yield path
    if os.path.exists(path):
        os.unlink(path)


@pytest.fixture
def worker_pool(db_path):
    """Create a WorkerPool instance with initialized queue schema."""
    jq = JobQueue(db_path)
    jq.init_schema()
    pool = WorkerPool(db_path, num_workers=2, poll_interval=0.1)
    pool.set_job_queue(jq)
    return pool


class TestHandlerRegistration:
    """Tests for handler registration and lookup."""

    def test_register_handler(self, worker_pool):
        def my_handler(payload):
            return payload["value"] * 2

        worker_pool.register_handler("double", my_handler)
        assert "double" in worker_pool.list_handlers()

    def test_get_handler(self, worker_pool):
        def my_handler(payload):
            return None

        worker_pool.register_handler("test", my_handler)
        handler = worker_pool.get_handler("test")
        assert handler is my_handler

    def test_get_nonexistent_handler(self, worker_pool):
        handler = worker_pool.get_handler("nonexistent")
        assert handler is None

    def test_unregister_handler(self, worker_pool):
        def my_handler(payload):
            return None

        worker_pool.register_handler("test", my_handler)
        worker_pool.unregister_handler("test")
        assert "test" not in worker_pool.list_handlers()

    def test_list_handlers(self, worker_pool):
        def h1(payload):
            return None

        def h2(payload):
            return None

        worker_pool.register_handler("handler1", h1)
        worker_pool.register_handler("handler2", h2)
        handlers = worker_pool.list_handlers()
        assert "handler1" in handlers
        assert "handler2" in handlers


class TestWorkerExecution:
    """Tests for job execution by workers."""

    def test_execute_simple_job(self, worker_pool):
        """Test that a worker can execute a simple job."""
        results = []

        def handler(payload):
            results.append(payload)
            return "done"

        worker_pool.register_handler("test", handler)
        jq = worker_pool._job_queue
        jq.create_queue("testq")
        jq.enqueue("test", payload={"key": "value"}, queue="testq")

        worker_pool.set_queues(["testq"])
        worker_pool.start()

        # Wait for job to be processed
        for _ in range(50):
            if results:
                break
            time.sleep(0.05)

        worker_pool.stop(wait=True)

        assert len(results) == 1
        assert results[0]["key"] == "value"

    def test_execute_multiple_jobs(self, worker_pool):
        """Test that workers can process multiple jobs."""
        results = []
        lock = threading.Lock()

        def handler(payload):
            with lock:
                results.append(payload["id"])
            return "done"

        worker_pool.register_handler("test", handler)
        jq = worker_pool._job_queue
        jq.create_queue("testq")

        for i in range(5):
            jq.enqueue("test", payload={"id": i}, queue="testq")

        worker_pool.set_queues(["testq"])
        worker_pool.start()

        # Wait for all jobs to be processed
        for _ in range(100):
            with lock:
                if len(results) >= 5:
                    break
            time.sleep(0.05)

        worker_pool.stop(wait=True)

        assert len(results) == 5
        assert set(results) == {0, 1, 2, 3, 4}

    def test_execute_failing_job(self, worker_pool):
        """Test that a failing job is properly handled."""
        jq = worker_pool._job_queue
        jq.create_queue("testq")

        def handler(payload):
            raise ValueError("Intentional error")

        worker_pool.register_handler("fail", handler)
        job = jq.enqueue("fail", payload={}, queue="testq")

        worker_pool.set_queues(["testq"])
        worker_pool.start()

        # Wait for the job to fail
        for _ in range(50):
            updated = jq.get_job(job.id)
            if updated.status.value in ("failed", "pending", "dead_letter"):
                break
            time.sleep(0.05)

        worker_pool.stop(wait=True)

        updated = jq.get_job(job.id)
        assert updated.attempts >= 1
        assert updated.error_message is not None

    def test_execute_timeout(self, worker_pool):
        """Test that job timeout is enforced."""
        jq = worker_pool._job_queue
        jq.create_queue("testq")

        def slow_handler(payload):
            time.sleep(10)
            return "done"

        worker_pool.register_handler("slow", slow_handler)
        job = jq.enqueue("slow", payload={}, queue="testq", timeout=1)

        worker_pool.set_queues(["testq"])
        worker_pool.start()

        # Wait for the timeout
        for _ in range(100):
            updated = jq.get_job(job.id)
            if updated.status.value in ("failed", "pending", "dead_letter"):
                break
            time.sleep(0.05)

        worker_pool.stop(wait=True)

        updated = jq.get_job(job.id)
        assert updated.attempts >= 1

    def test_missing_handler(self, worker_pool):
        """Test that a job with no registered handler fails gracefully."""
        jq = worker_pool._job_queue
        jq.create_queue("testq")
        job = jq.enqueue("nonexistent_handler", payload={}, queue="testq")

        worker_pool.set_queues(["testq"])
        worker_pool.start()

        # Wait for the job to fail
        for _ in range(50):
            updated = jq.get_job(job.id)
            if updated.status.value in ("failed", "pending", "dead_letter"):
                break
            time.sleep(0.05)

        worker_pool.stop(wait=True)

        updated = jq.get_job(job.id)
        assert updated.attempts >= 1


class TestWorkerLifecycle:
    """Tests for worker pool lifecycle management."""

    def test_start_stop(self, worker_pool):
        worker_pool.set_queues(["default"])
        worker_pool.start()
        assert worker_pool.is_running is True
        worker_pool.stop(wait=True)
        assert worker_pool.is_running is False

    def test_double_start_raises(self, worker_pool):
        worker_pool.set_queues(["default"])
        worker_pool.start()
        try:
            with pytest.raises(RuntimeError):
                worker_pool.start()
        finally:
            worker_pool.stop(wait=True)

    def test_stop_without_start(self, worker_pool):
        worker_pool.stop()  # Should not raise

    def test_active_thread_count(self, worker_pool):
        worker_pool.set_queues(["default"])
        worker_pool.start()
        assert worker_pool.active_thread_count == 2
        worker_pool.stop(wait=True)
        assert worker_pool.active_thread_count == 0


class TestQueueConfiguration:
    """Tests for queue configuration."""

    def test_set_queues(self, worker_pool):
        worker_pool.set_queues(["q1", "q2", "q3"])
        assert worker_pool._queues == ["q1", "q2", "q3"]

    def test_empty_queues_no_workers(self, worker_pool):
        worker_pool.set_queues([])
        worker_pool.start()
        # Should start but not crash
        time.sleep(0.1)
        worker_pool.stop(wait=True)


class TestCallbacks:
    """Tests for worker callbacks."""

    def test_on_job_complete_callback(self, worker_pool):
        completed_jobs = []

        def on_complete(job):
            completed_jobs.append(job)

        worker_pool.set_on_job_complete(on_complete)

        def handler(payload):
            return "done"

        worker_pool.register_handler("test", handler)
        jq = worker_pool._job_queue
        jq.create_queue("testq")
        jq.enqueue("test", payload={}, queue="testq")

        worker_pool.set_queues(["testq"])
        worker_pool.start()

        for _ in range(50):
            if completed_jobs:
                break
            time.sleep(0.05)

        worker_pool.stop(wait=True)
        assert len(completed_jobs) >= 1

    def test_on_job_failure_callback(self, worker_pool):
        failed_jobs = []

        def on_failure(job, error, tb):
            failed_jobs.append((job, error))

        worker_pool.set_on_job_failure(on_failure)

        def handler(payload):
            raise RuntimeError("test error")

        worker_pool.register_handler("fail", handler)
        jq = worker_pool._job_queue
        jq.create_queue("testq")
        jq.enqueue("fail", payload={}, queue="testq")

        worker_pool.set_queues(["testq"])
        worker_pool.start()

        for _ in range(50):
            if failed_jobs:
                break
            time.sleep(0.05)

        worker_pool.stop(wait=True)
        assert len(failed_jobs) >= 1
        assert "test error" in failed_jobs[0][1]
