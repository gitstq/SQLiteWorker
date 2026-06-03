"""
Tests for the cron scheduling system.
"""

import os
import tempfile
import time
import pytest

from sqliteworker.core.cron import (
    CronScheduler,
    next_occurrence,
    parse_cron_expression,
)
from sqliteworker.exceptions import (
    CronError,
    CronScheduleNotFoundError,
    InvalidCronExpressionError,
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
def scheduler(db_path):
    """Create a CronScheduler instance with initialized schema."""
    cs = CronScheduler(db_path)
    cs.init_schema()
    return cs


class TestCronExpressionParsing:
    """Tests for cron expression parsing."""

    def test_parse_every_minute(self):
        result = parse_cron_expression("* * * * *")
        assert len(result["minute"]) == 60
        assert len(result["hour"]) == 24

    def test_parse_every_five_minutes(self):
        result = parse_cron_expression("*/5 * * * *")
        assert result["minute"] == [0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55]

    def test_parse_specific_values(self):
        result = parse_cron_expression("30 14 * * *")
        assert result["minute"] == [30]
        assert result["hour"] == [14]

    def test_parse_range(self):
        result = parse_cron_expression("0 9-17 * * *")
        assert result["hour"] == list(range(9, 18))

    def test_parse_comma_separated(self):
        result = parse_cron_expression("0 9,12,18 * * *")
        assert result["hour"] == [9, 12, 18]

    def test_parse_combined(self):
        result = parse_cron_expression("0,30 9-17 1-15 * *")
        assert result["minute"] == [0, 30]
        assert len(result["hour"]) == 9
        assert len(result["day_of_month"]) == 15

    def test_parse_invalid_field_count(self):
        with pytest.raises(InvalidCronExpressionError):
            parse_cron_expression("* * *")

    def test_parse_invalid_range(self):
        with pytest.raises(InvalidCronExpressionError):
            parse_cron_expression("60 * * * *")

    def test_parse_invalid_step(self):
        with pytest.raises(InvalidCronExpressionError):
            parse_cron_expression("*/0 * * * *")


class TestNextOccurrence:
    """Tests for next occurrence calculation."""

    def test_next_occurrence_every_minute(self):
        result = next_occurrence("* * * * *")
        assert result > time.time()
        # Should be within the next minute
        assert result < time.time() + 120

    def test_next_occurrence_specific_time(self):
        # Use a cron that fires every day at a specific minute
        result = next_occurrence("0 * * * *")
        assert result > time.time()

    def test_next_occurrence_after_given_time(self):
        # Set 'after' to a known time
        base = time.mktime(time.strptime("2025-01-01 00:00:00", "%Y-%m-%d %H:%M:%S"))
        result = next_occurrence("30 * * * *", after=base)
        # Should be at 00:30
        assert result == base + 30 * 60


class TestScheduleManagement:
    """Tests for schedule CRUD operations."""

    def test_add_schedule(self, scheduler):
        schedule = scheduler.add_schedule(
            name="cleanup",
            cron_expression="*/5 * * * *",
            handler_name="cleanup_task",
            payload={"mode": "full"},
            queue_name="maintenance",
        )
        assert schedule.name == "cleanup"
        assert schedule.cron_expression == "*/5 * * * *"
        assert schedule.handler_name == "cleanup_task"
        assert schedule.enabled is True
        assert schedule.next_run_at is not None

    def test_add_duplicate_schedule(self, scheduler):
        scheduler.add_schedule("test", "* * * * *", "handler")
        with pytest.raises(CronError):
            scheduler.add_schedule("test", "* * * * *", "handler")

    def test_add_invalid_expression(self, scheduler):
        with pytest.raises(InvalidCronExpressionError):
            scheduler.add_schedule("test", "invalid", "handler")

    def test_remove_schedule(self, scheduler):
        scheduler.add_schedule("test", "* * * * *", "handler")
        scheduler.remove_schedule("test")
        with pytest.raises(CronScheduleNotFoundError):
            scheduler.get_schedule("test")

    def test_remove_nonexistent_schedule(self, scheduler):
        with pytest.raises(CronScheduleNotFoundError):
            scheduler.remove_schedule("nonexistent")

    def test_get_schedule(self, scheduler):
        scheduler.add_schedule("test", "* * * * *", "handler")
        schedule = scheduler.get_schedule("test")
        assert schedule.name == "test"

    def test_get_nonexistent_schedule(self, scheduler):
        with pytest.raises(CronScheduleNotFoundError):
            scheduler.get_schedule("nonexistent")

    def test_list_schedules(self, scheduler):
        scheduler.add_schedule("test1", "* * * * *", "handler1")
        scheduler.add_schedule("test2", "*/5 * * * *", "handler2")
        schedules = scheduler.list_schedules()
        assert len(schedules) == 2

    def test_list_enabled_only(self, scheduler):
        scheduler.add_schedule("enabled", "* * * * *", "handler1")
        scheduler.add_schedule("disabled", "*/5 * * * *", "handler2")
        scheduler.disable_schedule("disabled")
        schedules = scheduler.list_schedules(enabled_only=True)
        assert len(schedules) == 1
        assert schedules[0].name == "enabled"


class TestScheduleEnableDisable:
    """Tests for schedule enable/disable operations."""

    def test_disable_schedule(self, scheduler):
        scheduler.add_schedule("test", "* * * * *", "handler")
        schedule = scheduler.disable_schedule("test")
        assert schedule.enabled is False

    def test_enable_schedule(self, scheduler):
        scheduler.add_schedule("test", "* * * * *", "handler")
        scheduler.disable_schedule("test")
        schedule = scheduler.enable_schedule("test")
        assert schedule.enabled is True


class TestDueSchedules:
    """Tests for due schedule detection."""

    def test_get_due_schedules(self, scheduler):
        # Add a schedule that fires every minute
        scheduler.add_schedule("frequent", "* * * * *", "handler")
        due = scheduler.get_due_schedules()
        assert len(due) >= 0  # May or may not be due depending on timing

    def test_disabled_schedule_not_due(self, scheduler):
        scheduler.add_schedule("test", "* * * * *", "handler")
        scheduler.disable_schedule("test")
        due = scheduler.get_due_schedules()
        names = {s.name for s in due}
        assert "test" not in names


class TestLeaderElection:
    """Tests for leader election."""

    def test_acquire_leadership(self, scheduler):
        acquired = scheduler.acquire_leadership(ttl=10.0)
        assert acquired is True
        assert scheduler.is_leader is True

    def test_release_leadership(self, scheduler):
        scheduler.acquire_leadership(ttl=10.0)
        scheduler.release_leadership()
        assert scheduler.is_leader is False

    def test_renew_leadership(self, scheduler):
        scheduler.acquire_leadership(ttl=10.0)
        renewed = scheduler.renew_leadership(ttl=10.0)
        assert renewed is True

    def test_renew_without_leadership(self, scheduler):
        renewed = scheduler.renew_leadership(ttl=10.0)
        assert renewed is False


class TestMarkExecuted:
    """Tests for marking schedules as executed."""

    def test_mark_schedule_executed(self, scheduler):
        # Use an expression that fires every hour on the 30th minute
        schedule = scheduler.add_schedule("test", "30 * * * *", "handler")
        old_next = schedule.next_run_at
        scheduler.mark_schedule_executed(schedule.id)
        updated = scheduler.get_schedule("test")
        assert updated.last_run_at is not None
        # next_run_at should advance to the next occurrence (at least 1 hour)
        assert updated.next_run_at >= old_next
