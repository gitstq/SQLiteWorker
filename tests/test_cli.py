"""
Tests for the CLI management tool.
"""

import os
import tempfile
import time
import json
import pytest
from click.testing import CliRunner

from sqliteworker.cli.main import cli


@pytest.fixture
def db_path():
    """Create a temporary database file for testing."""
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    yield path
    if os.path.exists(path):
        os.unlink(path)


@pytest.fixture
def runner():
    """Create a Click CLI test runner."""
    return CliRunner()


class TestQueueCommands:
    """Tests for queue CLI commands."""

    def test_queue_list_empty(self, runner, db_path):
        result = runner.invoke(cli, ["--db", db_path, "queue", "list"])
        assert result.exit_code == 0
        assert "No queues found" in result.output

    def test_queue_create(self, runner, db_path):
        result = runner.invoke(cli, ["--db", db_path, "queue", "create", "emails"])
        assert result.exit_code == 0
        assert "created" in result.output

    def test_queue_list_after_create(self, runner, db_path):
        runner.invoke(cli, ["--db", db_path, "queue", "create", "emails"])
        result = runner.invoke(cli, ["--db", db_path, "queue", "list"])
        assert result.exit_code == 0
        assert "emails" in result.output

    def test_queue_stats_empty(self, runner, db_path):
        result = runner.invoke(cli, ["--db", db_path, "queue", "stats"])
        assert result.exit_code == 0

    def test_queue_stats_single(self, runner, db_path):
        runner.invoke(cli, ["--db", db_path, "queue", "create", "testq"])
        result = runner.invoke(cli, ["--db", db_path, "queue", "stats", "testq"])
        assert result.exit_code == 0
        assert "testq" in result.output

    def test_queue_delete(self, runner, db_path):
        runner.invoke(cli, ["--db", db_path, "queue", "create", "temp"])
        result = runner.invoke(
            cli, ["--db", db_path, "queue", "delete", "temp"],
            input="y\n"
        )
        assert result.exit_code == 0
        assert "deleted" in result.output

    def test_queue_jobs_empty(self, runner, db_path):
        runner.invoke(cli, ["--db", db_path, "queue", "create", "testq"])
        result = runner.invoke(cli, ["--db", db_path, "queue", "jobs", "testq"])
        assert result.exit_code == 0


class TestEnqueueCommand:
    """Tests for the enqueue CLI command."""

    def test_enqueue(self, runner, db_path):
        result = runner.invoke(
            cli,
            ["--db", db_path, "enqueue", "send_email",
             "--payload", json.dumps({"to": "test@example.com"})],
        )
        assert result.exit_code == 0
        assert "Job enqueued" in result.output

    def test_enqueue_with_queue(self, runner, db_path):
        result = runner.invoke(
            cli,
            ["--db", db_path, "enqueue", "task", "--queue", "custom"],
        )
        assert result.exit_code == 0

    def test_enqueue_invalid_payload(self, runner, db_path):
        result = runner.invoke(
            cli,
            ["--db", db_path, "enqueue", "task", "--payload", "not json"],
        )
        assert result.exit_code != 0


class TestDeadLetterCommands:
    """Tests for dead-letter CLI commands."""

    def test_dead_letter_list_empty(self, runner, db_path):
        result = runner.invoke(cli, ["--db", db_path, "dead-letter", "list"])
        assert result.exit_code == 0
        assert "No dead-letter jobs found" in result.output

    def test_dead_letter_with_jobs(self, runner, db_path):
        # Create a job and move it to dead letter
        from sqliteworker.core.queue import JobQueue
        jq = JobQueue(db_path)
        jq.init_schema()
        job = jq.enqueue("test", max_retries=1)
        jq.dequeue("default", limit=1)
        jq.fail_job(job.id, "Error 1")
        jq.dequeue("default", limit=1)
        jq.fail_job(job.id, "Error 2")

        result = runner.invoke(cli, ["--db", db_path, "dead-letter", "list"])
        assert result.exit_code == 0

    def test_dead_letter_retry(self, runner, db_path):
        from sqliteworker.core.queue import JobQueue
        jq = JobQueue(db_path)
        jq.init_schema()
        job = jq.enqueue("test", max_retries=1)
        jq.dequeue("default", limit=1)
        jq.fail_job(job.id, "Error 1")
        jq.dequeue("default", limit=1)
        jq.fail_job(job.id, "Error 2")

        result = runner.invoke(
            cli, ["--db", db_path, "dead-letter", "retry", str(job.id)]
        )
        assert result.exit_code == 0
        assert "retried" in result.output


class TestCronCommands:
    """Tests for cron CLI commands."""

    def test_cron_list_empty(self, runner, db_path):
        result = runner.invoke(cli, ["--db", db_path, "cron", "list"])
        assert result.exit_code == 0
        assert "No cron schedules found" in result.output

    def test_cron_add(self, runner, db_path):
        result = runner.invoke(
            cli,
            ["--db", db_path, "cron", "add", "cleanup", "*/5 * * * *", "cleanup_task"],
        )
        assert result.exit_code == 0
        assert "added" in result.output

    def test_cron_list_after_add(self, runner, db_path):
        runner.invoke(
            cli,
            ["--db", db_path, "cron", "add", "test", "* * * * *", "handler"],
        )
        result = runner.invoke(cli, ["--db", db_path, "cron", "list"])
        assert result.exit_code == 0
        assert "test" in result.output

    def test_cron_remove(self, runner, db_path):
        runner.invoke(
            cli,
            ["--db", db_path, "cron", "add", "test", "* * * * *", "handler"],
        )
        result = runner.invoke(
            cli, ["--db", db_path, "cron", "remove", "test"], input="y\n"
        )
        assert result.exit_code == 0

    def test_cron_enable_disable(self, runner, db_path):
        runner.invoke(
            cli,
            ["--db", db_path, "cron", "add", "test", "* * * * *", "handler"],
        )
        result = runner.invoke(cli, ["--db", db_path, "cron", "disable", "test"])
        assert result.exit_code == 0
        assert "disabled" in result.output

        result = runner.invoke(cli, ["--db", db_path, "cron", "enable", "test"])
        assert result.exit_code == 0
        assert "enabled" in result.output


class TestMetricsCommand:
    """Tests for the metrics CLI command."""

    def test_metrics(self, runner, db_path):
        result = runner.invoke(cli, ["--db", db_path, "metrics"])
        assert result.exit_code == 0
        assert "sw_" in result.output


class TestLockCommands:
    """Tests for lock CLI commands."""

    def test_lock_list_empty(self, runner, db_path):
        result = runner.invoke(cli, ["--db", db_path, "lock", "list"])
        assert result.exit_code == 0
        assert "No active locks found" in result.output

    def test_lock_cleanup(self, runner, db_path):
        result = runner.invoke(cli, ["--db", db_path, "lock", "cleanup"])
        assert result.exit_code == 0


class TestPubSubCommands:
    """Tests for pub/sub CLI commands."""

    def test_pubsub_topics_empty(self, runner, db_path):
        result = runner.invoke(cli, ["--db", db_path, "pubsub", "topics"])
        assert result.exit_code == 0
        assert "No topics found" in result.output

    def test_pubsub_publish(self, runner, db_path):
        result = runner.invoke(
            cli,
            ["--db", db_path, "pubsub", "publish", "events",
             "--payload", json.dumps({"type": "test"})],
        )
        assert result.exit_code == 0
        assert "published" in result.output

    def test_pubsub_consume(self, runner, db_path):
        runner.invoke(
            cli,
            ["--db", db_path, "pubsub", "publish", "events",
             "--payload", json.dumps({"type": "test"})],
        )
        result = runner.invoke(
            cli, ["--db", db_path, "pubsub", "consume", "events", "consumer1"]
        )
        assert result.exit_code == 0


class TestChainCommands:
    """Tests for chain CLI commands."""

    def test_chain_list_empty(self, runner, db_path):
        result = runner.invoke(cli, ["--db", db_path, "chain", "list"])
        assert result.exit_code == 0
        assert "No chain rules found" in result.output

    def test_chain_add(self, runner, db_path):
        result = runner.invoke(
            cli,
            ["--db", db_path, "chain", "add", "q1", "q2", "handler2"],
        )
        assert result.exit_code == 0
        assert "added" in result.output

    def test_chain_list_after_add(self, runner, db_path):
        runner.invoke(
            cli,
            ["--db", db_path, "chain", "add", "q1", "q2", "handler2"],
        )
        result = runner.invoke(cli, ["--db", db_path, "chain", "list"])
        assert result.exit_code == 0
        assert "q1" in result.output

    def test_chain_remove(self, runner, db_path):
        runner.invoke(
            cli,
            ["--db", db_path, "chain", "add", "q1", "q2", "handler2"],
        )
        result = runner.invoke(cli, ["--db", db_path, "chain", "remove", "1"])
        assert result.exit_code == 0
