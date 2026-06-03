"""
Cross-process notification via SQLite data_version polling.

Uses SQLite's PRAGMA data_version to detect changes made by other
processes to the same database file. This enables lightweight pub/sub
notification without any external dependencies.
"""

from __future__ import annotations

import logging
import sqlite3
import threading
import time
from typing import Callable, Optional

logger = logging.getLogger(__name__)


class Notifier:
    """Cross-process change notifier using SQLite data_version polling.

    SQLite's PRAGMA data_version returns a monotonically increasing integer
    that changes whenever any connection modifies the database. By polling
    this value, we can detect changes made by other processes or threads
    without requiring any external message broker.

    This notifier runs a background thread that polls data_version at a
    configurable interval and invokes registered callbacks when changes
    are detected.

    Attributes:
        db_path: Path to the SQLite database file.
        poll_interval: Seconds between data_version checks (default 0.5).
    """

    def __init__(self, db_path: str, poll_interval: float = 0.5):
        """Initialize the Notifier.

        Args:
            db_path: Path to the SQLite database file.
            poll_interval: Seconds between data_version checks.
        """
        self.db_path = db_path
        self.poll_interval = poll_interval
        self._callbacks: list[Callable[[], None]] = []
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._lock = threading.Lock()
        self._last_version: int = -1
        self._started = False

    def add_callback(self, callback: Callable[[], None]) -> None:
        """Register a callback to be invoked when database changes are detected.

        Args:
            callback: A callable that takes no arguments.
        """
        with self._lock:
            self._callbacks.append(callback)
        logger.debug("Registered notification callback: %s", callback)

    def remove_callback(self, callback: Callable[[], None]) -> None:
        """Remove a previously registered callback.

        Args:
            callback: The callable to remove.
        """
        with self._lock:
            try:
                self._callbacks.remove(callback)
                logger.debug("Removed notification callback: %s", callback)
            except ValueError:
                logger.warning("Callback not found for removal: %s", callback)

    def start(self) -> None:
        """Start the background polling thread.

        Raises:
            RuntimeError: If the notifier is already running.
        """
        if self._started:
            raise RuntimeError("Notifier is already running")

        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._poll_loop,
            name="sqliteworker-notifier",
            daemon=True,
        )
        self._thread.start()
        self._started = True
        logger.info(
            "Notifier started (poll_interval=%.2fs, db=%s)",
            self.poll_interval,
            self.db_path,
        )

    def stop(self) -> None:
        """Stop the background polling thread.

        Blocks until the polling thread has terminated.
        """
        if not self._started:
            return

        self._stop_event.set()
        if self._thread is not None:
            self._thread.join(timeout=self.poll_interval * 3)
            self._thread = None
        self._started = False
        logger.info("Notifier stopped")

    def notify(self) -> None:
        """Manually trigger all registered callbacks.

        This is useful for in-process notifications where we know a change
        has just been made and want to notify immediately without waiting
        for the next poll cycle.
        """
        self._invoke_callbacks()

    def _get_data_version(self) -> int:
        """Query the current data_version from SQLite.

        Returns:
            The current data_version integer, or -1 if the query fails.
        """
        try:
            conn = sqlite3.connect(self.db_path, uri=True)
            try:
                cursor = conn.execute("PRAGMA data_version")
                row = cursor.fetchone()
                return row[0] if row else -1
            finally:
                conn.close()
        except sqlite3.Error as e:
            logger.error("Failed to query data_version: %s", e)
            return -1

    def _poll_loop(self) -> None:
        """Background polling loop that checks for data_version changes."""
        logger.debug("Notifier poll loop started")
        while not self._stop_event.is_set():
            try:
                current_version = self._get_data_version()
                if current_version == -1:
                    self._stop_event.wait(self.poll_interval)
                    continue

                if self._last_version == -1:
                    # First poll -- just record the baseline version
                    self._last_version = current_version
                elif current_version != self._last_version:
                    logger.debug(
                        "Data version changed: %d -> %d",
                        self._last_version,
                        current_version,
                    )
                    self._last_version = current_version
                    self._invoke_callbacks()
            except Exception as e:
                logger.error("Error in notifier poll loop: %s", e, exc_info=True)

            self._stop_event.wait(self.poll_interval)

        logger.debug("Notifier poll loop exited")

    def _invoke_callbacks(self) -> None:
        """Invoke all registered callbacks.

        Callbacks are invoked sequentially. If a callback raises an exception,
        it is logged but does not prevent other callbacks from being invoked.
        """
        with self._lock:
            callbacks = list(self._callbacks)

        for callback in callbacks:
            try:
                callback()
            except Exception as e:
                logger.error(
                    "Notification callback %s raised exception: %s",
                    callback,
                    e,
                    exc_info=True,
                )

    @property
    def is_running(self) -> bool:
        """Check whether the notifier is currently running.

        Returns:
            True if the notifier is running, False otherwise.
        """
        return self._started
