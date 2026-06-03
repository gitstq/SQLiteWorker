"""
Prometheus metrics export for SQLiteWorker.

Provides a lightweight metrics collector that tracks job processing
statistics and renders them in Prometheus exposition format. No
external dependencies required -- metrics are stored in memory
and rendered as text.
"""

from __future__ import annotations

import logging
import threading
import time
from collections import defaultdict
from typing import Dict, Optional

logger = logging.getLogger(__name__)


class MetricType:
    """Prometheus metric type constants."""

    COUNTER = "counter"
    GAUGE = "gauge"
    HISTOGRAM = "histogram"
    SUMMARY = "summary"


class Metric:
    """Represents a single Prometheus metric.

    Attributes:
        name: Metric name (e.g., 'sw_jobs_total').
        type: Metric type (counter, gauge, histogram, summary).
        help_text: Help text for the metric.
        labels: Label names for this metric.
    """

    def __init__(
        self,
        name: str,
        metric_type: str,
        help_text: str = "",
        labels: Optional[list] = None,
    ):
        """Initialize a Metric.

        Args:
            name: Metric name.
            metric_type: One of MetricType constants.
            help_text: Description of the metric.
            labels: Optional list of label names.
        """
        self.name = name
        self.type = metric_type
        self.help_text = help_text
        self.labels = labels or []
        self._values: Dict[tuple, float] = {}
        self._lock = threading.Lock()

    def set(self, value: float, labels: Optional[Dict[str, str]] = None) -> None:
        """Set a metric value.

        Args:
            value: The metric value.
            labels: Optional label key-value pairs.
        """
        key = self._make_key(labels)
        with self._lock:
            self._values[key] = value

    def inc(self, amount: float = 1.0, labels: Optional[Dict[str, str]] = None) -> None:
        """Increment a metric value.

        Args:
            amount: Amount to increment by.
            labels: Optional label key-value pairs.
        """
        key = self._make_key(labels)
        with self._lock:
            self._values[key] = self._values.get(key, 0.0) + amount

    def get(self, labels: Optional[Dict[str, str]] = None) -> float:
        """Get a metric value.

        Args:
            labels: Optional label key-value pairs.

        Returns:
            The current metric value.
        """
        key = self._make_key(labels)
        with self._lock:
            return self._values.get(key, 0.0)

    def _make_key(self, labels: Optional[Dict[str, str]]) -> tuple:
        """Create a hashable key from label values.

        Args:
            labels: Label key-value pairs.

        Returns:
            A tuple of label values in order.
        """
        if not labels:
            return ()
        return tuple(labels.get(label, "") for label in self.labels)

    def render_samples(self) -> str:
        """Render metric samples in Prometheus text format.

        Returns:
            A string of metric sample lines.
        """
        lines = []
        with self._lock:
            for key, value in sorted(self._values.items()):
                if key:
                    label_str = ",".join(
                        f'{name}="{val}"'
                        for name, val in zip(self.labels, key)
                    )
                    lines.append(f"{self.name}{{{label_str}}} {value}")
                else:
                    lines.append(f"{self.name} {value}")
        return "\n".join(lines)


class MetricsCollector:
    """Collects and exports Prometheus metrics for SQLiteWorker.

    Tracks job counts, processing times, failure rates, and queue
    depths. Metrics can be rendered in Prometheus exposition format
    for scraping by a Prometheus server.

    Example output:
        # HELP sw_jobs_enqueued_total Total number of jobs enqueued
        # TYPE sw_jobs_enqueued_total counter
        sw_jobs_enqueued_total{queue="default",handler="send_email"} 42
    """

    def __init__(self):
        """Initialize the MetricsCollector with standard metrics."""
        # Job counters
        self.jobs_enqueued = Metric(
            "sw_jobs_enqueued_total",
            MetricType.COUNTER,
            "Total number of jobs enqueued",
            labels=["queue", "handler"],
        )
        self.jobs_completed = Metric(
            "sw_jobs_completed_total",
            MetricType.COUNTER,
            "Total number of jobs completed successfully",
            labels=["queue", "handler"],
        )
        self.jobs_failed = Metric(
            "sw_jobs_failed_total",
            MetricType.COUNTER,
            "Total number of jobs that failed",
            labels=["queue", "handler"],
        )

        # Queue depth gauges
        self.queue_depth_pending = Metric(
            "sw_queue_depth_pending",
            MetricType.GAUGE,
            "Number of pending jobs in queue",
            labels=["queue"],
        )
        self.queue_depth_running = Metric(
            "sw_queue_depth_running",
            MetricType.GAUGE,
            "Number of running jobs in queue",
            labels=["queue"],
        )
        self.queue_depth_dead_letter = Metric(
            "sw_queue_depth_dead_letter",
            MetricType.GAUGE,
            "Number of dead-letter jobs in queue",
            labels=["queue"],
        )

        # Processing time
        self.processing_time = Metric(
            "sw_job_processing_time_seconds",
            MetricType.GAUGE,
            "Job processing time in seconds",
            labels=["queue"],
        )

        self._all_metrics = [
            self.jobs_enqueued,
            self.jobs_completed,
            self.jobs_failed,
            self.queue_depth_pending,
            self.queue_depth_running,
            self.queue_depth_dead_letter,
            self.processing_time,
        ]

    def record_job_enqueued(self, queue: str, handler: str) -> None:
        """Record a job being enqueued.

        Args:
            queue: Queue name.
            handler: Handler name.
        """
        self.jobs_enqueued.inc(labels={"queue": queue, "handler": handler})

    def record_job_completed(self, queue: str, handler: str) -> None:
        """Record a job completing successfully.

        Args:
            queue: Queue name.
            handler: Handler name.
        """
        self.jobs_completed.inc(labels={"queue": queue, "handler": handler})

    def record_job_failed(self, queue: str, handler: str) -> None:
        """Record a job failing.

        Args:
            queue: Queue name.
            handler: Handler name.
        """
        self.jobs_failed.inc(labels={"queue": queue, "handler": handler})

    def record_processing_time(self, queue: str, elapsed: float) -> None:
        """Record job processing time.

        Args:
            queue: Queue name.
            elapsed: Processing time in seconds.
        """
        self.processing_time.set(elapsed, labels={"queue": queue})

    def set_queue_depth(
        self,
        queue: str,
        pending: int,
        running: int,
        dead_letter: int,
    ) -> None:
        """Set current queue depth metrics.

        Args:
            queue: Queue name.
            pending: Number of pending jobs.
            running: Number of running jobs.
            dead_letter: Number of dead-letter jobs.
        """
        self.queue_depth_pending.set(float(pending), labels={"queue": queue})
        self.queue_depth_running.set(float(running), labels={"queue": queue})
        self.queue_depth_dead_letter.set(float(dead_letter), labels={"queue": queue})

    def render(self) -> str:
        """Render all metrics in Prometheus exposition format.

        Returns:
            A string in Prometheus text exposition format.
        """
        lines = []
        for metric in self._all_metrics:
            lines.append(f"# HELP {metric.name} {metric.help_text}")
            lines.append(f"# TYPE {metric.name} {metric.type}")
            lines.append(metric.render_samples())
            lines.append("")
        return "\n".join(lines).strip()

    def reset(self) -> None:
        """Reset all metric values to zero."""
        for metric in self._all_metrics:
            with metric._lock:
                metric._values.clear()
        logger.debug("Metrics reset")
