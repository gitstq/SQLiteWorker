"""
Tests for the named locks and rate limiting system.
"""

import os
import tempfile
import time
import pytest

from sqliteworker.core.locks import NamedLock, RateLimiter
from sqliteworker.exceptions import LockAcquisitionError, LockNotHeldError, RateLimitError


@pytest.fixture
def db_path():
    """Create a temporary database file for testing."""
    fd, path = tempfile.mkstemp(suffix=".db")
    os.close(fd)
    yield path
    if os.path.exists(path):
        os.unlink(path)


@pytest.fixture
def locks(db_path):
    """Create a NamedLock instance with initialized schema."""
    nl = NamedLock(db_path)
    nl.init_schema()
    return nl


@pytest.fixture
def rate_limiter(db_path):
    """Create a RateLimiter instance with initialized schema."""
    rl = RateLimiter(db_path)
    rl.init_schema()
    return rl


class TestNamedLocks:
    """Tests for named lock operations."""

    def test_acquire_lock(self, locks):
        acquired = locks.acquire("test_lock", owner="worker1", ttl=30.0)
        assert acquired is True

    def test_acquire_lock_auto_owner(self, locks):
        acquired = locks.acquire("test_lock")
        assert acquired is True

    def test_acquire_locked_lock_fails(self, locks):
        locks.acquire("test_lock", owner="worker1", ttl=30.0)
        acquired = locks.acquire("test_lock", owner="worker2")
        assert acquired is False

    def test_acquire_expired_lock(self, locks):
        locks.acquire("test_lock", owner="worker1", ttl=0.001)
        time.sleep(0.01)
        acquired = locks.acquire("test_lock", owner="worker2")
        assert acquired is True

    def test_acquire_with_wait(self, locks):
        locks.acquire("test_lock", owner="worker1", ttl=0.5)
        start = time.time()
        acquired = locks.acquire("test_lock", owner="worker2", wait=1.0, retry_interval=0.1)
        elapsed = time.time() - start
        assert acquired is True
        assert elapsed >= 0.3  # Should have waited for expiry

    def test_release_lock(self, locks):
        locks.acquire("test_lock", owner="worker1")
        released = locks.release("test_lock", owner="worker1")
        assert released is True

    def test_release_wrong_owner(self, locks):
        locks.acquire("test_lock", owner="worker1")
        released = locks.release("test_lock", owner="worker2")
        assert released is False

    def test_release_any_owner(self, locks):
        locks.acquire("test_lock", owner="worker1")
        released = locks.release("test_lock")
        assert released is True

    def test_release_nonexistent_lock(self, locks):
        with pytest.raises(LockNotHeldError):
            locks.release("nonexistent", owner="worker1")

    def test_is_locked(self, locks):
        locks.acquire("test_lock", owner="worker1", ttl=30.0)
        assert locks.is_locked("test_lock") is True

    def test_is_not_locked(self, locks):
        assert locks.is_locked("nonexistent") is False

    def test_is_not_locked_after_release(self, locks):
        locks.acquire("test_lock", owner="worker1")
        locks.release("test_lock", owner="worker1")
        assert locks.is_locked("test_lock") is False

    def test_is_not_locked_after_expiry(self, locks):
        locks.acquire("test_lock", owner="worker1", ttl=0.001)
        time.sleep(0.01)
        assert locks.is_locked("test_lock") is False

    def test_get_lock_info(self, locks):
        locks.acquire("test_lock", owner="worker1", ttl=30.0)
        info = locks.get_lock_info("test_lock")
        assert info is not None
        assert info["name"] == "test_lock"
        assert info["owner"] == "worker1"
        assert info["is_expired"] is False

    def test_get_lock_info_nonexistent(self, locks):
        info = locks.get_lock_info("nonexistent")
        assert info is None

    def test_reacquire_own_lock(self, locks):
        locks.acquire("test_lock", owner="worker1", ttl=30.0)
        acquired = locks.acquire("test_lock", owner="worker1")
        assert acquired is True

    def test_cleanup_expired(self, locks):
        locks.acquire("lock1", owner="w1", ttl=0.001)
        locks.acquire("lock2", owner="w2", ttl=30.0)
        time.sleep(0.01)
        count = locks.cleanup_expired()
        assert count == 1
        assert locks.is_locked("lock1") is False
        assert locks.is_locked("lock2") is True


class TestRateLimiter:
    """Tests for rate limiting operations."""

    def test_configure(self, rate_limiter):
        rate_limiter.configure("api:send", max_tokens=5, refill_rate=1.0)
        info = rate_limiter.get_info("api:send")
        assert info is not None
        assert info["max_tokens"] == 5.0
        assert info["refill_rate"] == 1.0

    def test_consume_tokens(self, rate_limiter):
        rate_limiter.configure("api:send", max_tokens=3, refill_rate=1.0)
        assert rate_limiter.consume("api:send", 1.0) is True
        assert rate_limiter.consume("api:send", 1.0) is True
        assert rate_limiter.consume("api:send", 1.0) is True
        assert rate_limiter.consume("api:send", 1.0) is False

    def test_check_tokens(self, rate_limiter):
        rate_limiter.configure("api:send", max_tokens=2, refill_rate=1.0)
        assert rate_limiter.check("api:send", 1.0) is True
        assert rate_limiter.check("api:send", 3.0) is False

    def test_check_without_config(self, rate_limiter):
        assert rate_limiter.check("unconfigured", 1.0) is True

    def test_consume_without_config(self, rate_limiter):
        assert rate_limiter.consume("unconfigured", 1.0) is True

    def test_token_refill(self, rate_limiter):
        rate_limiter.configure("api:send", max_tokens=1, refill_rate=100.0)
        rate_limiter.consume("api:send", 1.0)
        assert rate_limiter.consume("api:send", 1.0) is False
        time.sleep(0.05)
        assert rate_limiter.consume("api:send", 1.0) is True

    def test_get_info(self, rate_limiter):
        rate_limiter.configure("api:send", max_tokens=10, refill_rate=2.0)
        info = rate_limiter.get_info("api:send")
        assert info["key"] == "api:send"
        assert info["max_tokens"] == 10.0
        assert info["refill_rate"] == 2.0

    def test_get_info_nonexistent(self, rate_limiter):
        info = rate_limiter.get_info("nonexistent")
        assert info is None

    def test_reset(self, rate_limiter):
        rate_limiter.configure("api:send", max_tokens=5, refill_rate=1.0)
        rate_limiter.consume("api:send", 5.0)
        rate_limiter.reset("api:send")
        assert rate_limiter.consume("api:send", 5.0) is True
