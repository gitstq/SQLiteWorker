"""
Tests for the job queue management system.
"""

import os
import sqlite3
import tempfile
import time
import pytest

from sqliteworker.core.queue import JobQueue
from sqliteworker.core.models import JobStatus, QueueType
from sqliteworker.exceptions import (
    JobNotFoundError,
    QueueAlreadyExistsError,
    QueueNotFoundError,
)


@pytest.fixture
def db_path():
    """Create a temporary database file for testing."""
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    yield path
    if os.path.exists(path):
        os.unlink(path)


@pytest.fixture
def queue(db_path):
    """Create a JobQueue instance with initialized schema."""
    jq = JobQueue(db_path)
    jq.init_schema()
    return jq


class TestQueueManagement:
    """Tests for queue CRUD operations."""

    def test_create_queue(self, queue):
        q = queue.create_queue("emails", max_retries=5, retry_delay=10.0)
        assert q.name == "emails"
        assert q.max_retries == 5
        assert q.retry_delay == 10.0

    def test_create_duplicate_queue(self, queue):
        queue.create_queue("emails")
        with pytest.raises(QueueAlreadyExistsError):
            queue.create_queue("emails")

    def test_get_queue(self, queue):
        queue.create_queue("emails")
        q = queue.get_queue("emails")
        assert q.name == "emails"

    def test_get_nonexistent_queue(self, queue):
        with pytest.raises(QueueNotFoundError):
            queue.get_queue("nonexistent")

    def test_list_queues(self, queue):
        queue.create_queue("emails")
        queue.create_queue("notifications")
        queues = queue.list_queues()
        names = {q.name for q in queues}
        assert "emails" in names
        assert "notifications" in names

    def test_delete_queue(self, queue):
        queue.create_queue("emails")
        queue.delete_queue("emails")
        with pytest.raises(QueueNotFoundError):
            queue.get_queue("emails")

    def test_delete_nonexistent_queue(self, queue):
        with pytest.raises(QueueNotFoundError):
            queue.delete_queue("nonexistent")

    def test_ensure_queue(self, queue):
        q = queue.ensure_queue("auto_created")
        assert q.name == "auto_created"
        # Calling again should return existing
        q2 = queue.ensure_queue("auto_created")
        assert q2.name == "auto_created"


class TestJobEnqueue:
    """Tests for job enqueue operations."""

    def test_enqueue_basic(self, queue):
        job = queue.enqueue("send_email", payload={"to": "test@example.com"})
        assert job.id is not None
        assert job.handler_name == "send_email"
        assert job.status == JobStatus.PENDING
        assert job.payload == {"to": "test@example.com"}

    def test_enqueue_with_priority(self, queue):
        job = queue.enqueue("task", priority=10)
        assert job.priority == 10

    def test_enqueue_with_delay(self, queue):
        job = queue.enqueue("task", delay=60.0)
        assert job.scheduled_at > 0

    def test_enqueue_with_custom_retries(self, queue):
        job = queue.enqueue("task", max_retries=5, retry_delay=30.0)
        assert job.max_retries == 5
        assert job.retry_delay == 30.0

    def test_enqueue_with_unique_key(self, queue):
        job1 = queue.enqueue("task", unique_key="unique_1")
        job2 = queue.enqueue("task", unique_key="unique_1")
        assert job1.id == job2.id

    def test_enqueue_creates_queue(self, queue):
        queue.enqueue("task", queue="new_queue")
        q = queue.get_queue("new_queue")
        assert q.name == "new_queue"

    def test_enqueue_with_chain(self, queue):
        job = queue.enqueue(
            "step1",
            chain_queue="next_queue",
            chain_handler="step2",
            chain_payload={"prev": "{result}"},
        )
        assert job.chain_queue == "next_queue"
        assert job.chain_handler == "step2"


class TestJobDequeue:
    """Tests for job dequeue operations."""

    def test_dequeue_basic(self, queue):
        queue.enqueue("task", queue="testq")
        jobs = queue.dequeue("testq", limit=1)
        assert len(jobs) == 1
        assert jobs[0].status == JobStatus.RUNNING

    def test_dequeue_empty_queue(self, queue):
        queue.ensure_queue("emptyq")
        jobs = queue.dequeue("emptyq", limit=1)
        assert len(jobs) == 0

    def test_dequeue_priority_order(self, queue):
        queue.enqueue("low", queue="pq", priority=1)
        queue.enqueue("high", queue="pq", priority=10)
        queue.enqueue("mid", queue="pq", priority=5)

        jobs = queue.dequeue("pq", limit=3)
        assert len(jobs) == 3
        assert jobs[0].priority == 10
        assert jobs[1].priority == 5
        assert jobs[2].priority == 1

    def test_dequeue_delayed_job(self, queue):
        queue.enqueue("delayed", delay=99999.0)
        jobs = queue.dequeue("default", limit=1)
        assert len(jobs) == 0

    def test_dequeue_limit(self, queue):
        for i in range(5):
            queue.enqueue("task")
        jobs = queue.dequeue("default", limit=2)
        assert len(jobs) == 2


class TestJobCompletion:
    """Tests for job completion and failure handling."""

    def test_complete_job(self, queue):
        job = queue.enqueue("task")
        queue.dequeue("default", limit=1)
        completed = queue.complete_job(job.id, result={"status": "ok"})
        assert completed.status == JobStatus.COMPLETED
        assert completed.result == {"status": "ok"}

    def test_complete_nonexistent_job(self, queue):
        with pytest.raises(JobNotFoundError):
            queue.complete_job(99999)

    def test_fail_job_with_retries(self, queue):
        job = queue.enqueue("task", max_retries=3, retry_delay=1.0)
        queue.dequeue("default", limit=1)
        failed = queue.fail_job(job.id, "Something went wrong")
        assert failed.status == JobStatus.PENDING
        assert failed.attempts == 1

    def test_fail_job_exhausted_retries(self, queue):
        job = queue.enqueue("task", max_retries=1)
        queue.dequeue("default", limit=1)
        queue.fail_job(job.id, "Error 1")
        queue.dequeue("default", limit=1)
        failed = queue.fail_job(job.id, "Error 2")
        assert failed.status == JobStatus.DEAD_LETTER

    def test_cancel_job(self, queue):
        job = queue.enqueue("task")
        cancelled = queue.cancel_job(job.id)
        assert cancelled.status == JobStatus.CANCELLED


class TestJobRetrieval:
    """Tests for job retrieval operations."""

    def test_get_job(self, queue):
        job = queue.enqueue("task")
        retrieved = queue.get_job(job.id)
        assert retrieved.id == job.id
        assert retrieved.handler_name == "task"

    def test_get_nonexistent_job(self, queue):
        with pytest.raises(JobNotFoundError):
            queue.get_job(99999)

    def test_list_jobs(self, queue):
        queue.enqueue("task1")
        queue.enqueue("task2")
        jobs = queue.list_jobs()
        assert len(jobs) == 2

    def test_list_jobs_by_status(self, queue):
        job1 = queue.enqueue("task1")
        job2 = queue.enqueue("task2")
        # Dequeue both, complete job1, leave job2 as running
        queue.dequeue("default", limit=2)
        queue.complete_job(job1.id)

        pending = queue.list_jobs(status=JobStatus.PENDING)
        completed = queue.list_jobs(status=JobStatus.COMPLETED)
        running = queue.list_jobs(status=JobStatus.RUNNING)
        assert len(completed) == 1
        assert len(running) == 1

    def test_list_jobs_by_handler(self, queue):
        queue.enqueue("handler_a")
        queue.enqueue("handler_b")
        jobs = queue.list_jobs(handler="handler_a")
        assert len(jobs) == 1


class TestDeadLetterQueue:
    """Tests for dead-letter queue operations."""

    def test_list_dead_letter_jobs(self, queue):
        job = queue.enqueue("task", max_retries=1)
        queue.dequeue("default", limit=1)
        queue.fail_job(job.id, "Error 1")
        queue.dequeue("default", limit=1)
        queue.fail_job(job.id, "Error 2")

        dlq_jobs = queue.list_dead_letter_jobs()
        assert len(dlq_jobs) == 1

    def test_retry_dead_letter_job(self, queue):
        job = queue.enqueue("task", max_retries=1)
        queue.dequeue("default", limit=1)
        queue.fail_job(job.id, "Error 1")
        queue.dequeue("default", limit=1)
        queue.fail_job(job.id, "Error 2")

        retried = queue.retry_dead_letter_job(job.id)
        assert retried.status == JobStatus.PENDING
        assert retried.attempts == 0

    def test_delete_dead_letter_job(self, queue):
        job = queue.enqueue("task", max_retries=1)
        queue.dequeue("default", limit=1)
        queue.fail_job(job.id, "Error 1")
        queue.dequeue("default", limit=1)
        queue.fail_job(job.id, "Error 2")

        queue.delete_dead_letter_job(job.id)
        with pytest.raises(JobNotFoundError):
            queue.get_job(job.id)


class TestQueueStats:
    """Tests for queue statistics."""

    def test_get_queue_stats(self, queue):
        queue.enqueue("task1")
        queue.enqueue("task2")
        stats = queue.get_queue_stats("default")
        assert stats.total_jobs == 2
        assert stats.pending_jobs == 2

    def test_get_all_stats(self, queue):
        queue.enqueue("task", queue="q1")
        queue.enqueue("task", queue="q2")
        all_stats = queue.get_all_stats()
        assert len(all_stats) == 2


class TestPurge:
    """Tests for job purging."""

    def test_purge_completed(self, queue):
        job = queue.enqueue("task")
        queue.dequeue("default", limit=1)
        queue.complete_job(job.id)

        # Use a very old cutoff - should not match recently completed jobs
        count = queue.purge_completed(older_than=time.time() - 100)
        assert count == 0

        # Use a future cutoff - should match all completed jobs
        count = queue.purge_completed(older_than=time.time() + 100)
        assert count >= 1
