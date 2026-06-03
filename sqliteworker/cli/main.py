"""
CLI management tool for SQLiteWorker.

Provides command-line interface for inspecting queues, replaying
dead-letter jobs, viewing metrics, and managing cron schedules.
Built with Click for a clean, user-friendly experience.
"""

from __future__ import annotations

import json
import os
import sys
import time
from typing import Optional

import click

# Default database path
DEFAULT_DB = "jobs.db"


def _get_db_path(ctx: click.Context) -> str:
    """Get the database path from the CLI context or default.

    Args:
        ctx: Click context.

    Returns:
        The database file path.
    """
    return ctx.obj.get("db_path", DEFAULT_DB)


def _init_schema(ctx: click.Context) -> None:
    """Initialize all database schemas.

    Args:
        ctx: Click context.
    """
    from ..core.engine import SQLiteWorker

    engine = SQLiteWorker(db_path=_get_db_path(ctx))
    engine.init()


def _print_json(data) -> None:
    """Pretty-print data as JSON to stdout.

    Args:
        data: JSON-serializable data to print.
    """
    click.echo(json.dumps(data, indent=2, default=str))


def _print_table(headers: list, rows: list) -> None:
    """Print data in a formatted table.

    Args:
        headers: List of column header strings.
        rows: List of row data (each row is a list of strings).
    """
    if not rows:
        click.echo("No data to display.")
        return

    # Calculate column widths
    col_widths = [len(str(h)) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            if i < len(col_widths):
                col_widths[i] = max(col_widths[i], len(str(cell)))

    # Print header
    header_line = " | ".join(
        str(h).ljust(col_widths[i]) for i, h in enumerate(headers)
    )
    click.echo(header_line)
    click.echo("-+-".join("-" * w for w in col_widths))

    # Print rows
    for row in rows:
        line = " | ".join(
            str(cell).ljust(col_widths[i]) if i < len(col_widths) else str(cell)
            for i, cell in enumerate(row)
        )
        click.echo(line)


@click.group()
@click.option(
    "--db",
    "db_path",
    default=DEFAULT_DB,
    envvar="SQLITEWORKER_DB",
    help="Path to the SQLite database file.",
    show_default=True,
)
@click.option(
    "--verbose", "-v",
    is_flag=True,
    default=False,
    help="Enable verbose output.",
)
@click.pass_context
def cli(ctx: click.Context, db_path: str, verbose: bool) -> None:
    """SQLiteWorker - SQLite-native background job engine.

    A lightweight job processing system that turns any SQLite database
    into a full-featured background job engine. No Redis, no Celery,
    no message broker needed.
    """
    ctx.ensure_object(dict)
    ctx.obj["db_path"] = db_path
    ctx.obj["verbose"] = verbose


# --- Worker Commands ---

@cli.group()
@click.pass_context
def worker(ctx: click.Context) -> None:
    """Manage worker processes."""
    pass


@worker.command(name="start")
@click.option(
    "--queues", "-q",
    multiple=True,
    help="Queues to process (default: all).",
)
@click.option(
    "--workers", "-w",
    default=4,
    type=int,
    help="Number of worker threads.",
    show_default=True,
)
@click.option(
    "--poll-interval",
    default=1.0,
    type=float,
    help="Seconds between dequeue attempts.",
    show_default=True,
)
@click.option(
    "--no-cron",
    is_flag=True,
    default=False,
    help="Disable cron scheduling.",
)
@click.pass_context
def worker_start(
    ctx: click.Context,
    queues: tuple,
    workers: int,
    poll_interval: float,
    no_cron: bool,
) -> None:
    """Start worker threads to process jobs."""
    db_path = _get_db_path(ctx)
    verbose = ctx.obj.get("verbose", False)

    if verbose:
        click.echo(f"Starting SQLiteWorker (db={db_path}, workers={workers})")

    try:
        from ..core.engine import SQLiteWorker

        engine = SQLiteWorker(
            db_path=db_path,
            num_workers=workers,
            poll_interval=poll_interval,
            enable_cron=not no_cron,
        )
        engine.init()

        # Discover and load decorated handlers
        try:
            from ..decorators import load_registered_jobs, load_registered_schedules
            job_count = load_registered_jobs(engine)
            schedule_count = load_registered_schedules(engine)
            if verbose and (job_count or schedule_count):
                click.echo(
                    f"Loaded {job_count} handlers and {schedule_count} schedules from decorators"
                )
        except ImportError:
            pass

        queue_list = list(queues) if queues else None
        engine.start_workers(queues=queue_list)

        if verbose:
            click.echo("Workers started. Press Ctrl+C to stop.")

        # Keep the main thread alive
        try:
            while engine.is_running:
                time.sleep(1)
        except KeyboardInterrupt:
            click.echo("\nShutting down...")
            engine.stop_workers(wait=True)
            click.echo("Workers stopped.")

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        if verbose:
            import traceback
            traceback.print_exc()
        sys.exit(1)


# --- Queue Commands ---

@cli.group()
@click.pass_context
def queue(ctx: click.Context) -> None:
    """Inspect and manage job queues."""
    pass


@queue.command(name="list")
@click.pass_context
def queue_list(ctx: click.Context) -> None:
    """List all registered queues."""
    try:
        _init_schema(ctx)
        from ..core.queue import JobQueue

        jq = JobQueue(_get_db_path(ctx))
        queues = jq.list_queues()

        if not queues:
            click.echo("No queues found.")
            return

        rows = []
        for q in queues:
            rows.append([
                q.name,
                q.queue_type.value,
                str(q.max_retries),
                f"{q.retry_delay:.1f}s",
                time.ctime(q.created_at),
            ])

        _print_table(["Name", "Type", "Max Retries", "Retry Delay", "Created"], rows)

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@queue.command(name="stats")
@click.argument("queue_name", required=False)
@click.pass_context
def queue_stats(ctx: click.Context, queue_name: Optional[str]) -> None:
    """Show statistics for queues."""
    try:
        _init_schema(ctx)
        from ..core.queue import JobQueue

        jq = JobQueue(_get_db_path(ctx))

        if queue_name:
            stats_list = [jq.get_queue_stats(queue_name)]
        else:
            stats_list = jq.get_all_stats()

        if not stats_list:
            click.echo("No queues found.")
            return

        rows = []
        for s in stats_list:
            rows.append([
                s.queue_name,
                str(s.total_jobs),
                str(s.pending_jobs),
                str(s.running_jobs),
                str(s.completed_jobs),
                str(s.failed_jobs),
                str(s.dead_letter_jobs),
                f"{s.avg_processing_time:.3f}s",
            ])

        _print_table(
            ["Queue", "Total", "Pending", "Running", "Completed", "Failed", "DLQ", "Avg Time"],
            rows,
        )

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@queue.command(name="create")
@click.argument("name")
@click.option("--max-retries", default=3, type=int, help="Default max retries.", show_default=True)
@click.option("--retry-delay", default=5.0, type=float, help="Default retry delay in seconds.", show_default=True)
@click.pass_context
def queue_create(ctx: click.Context, name: str, max_retries: int, retry_delay: float) -> None:
    """Create a new queue."""
    try:
        _init_schema(ctx)
        from ..core.queue import JobQueue

        jq = JobQueue(_get_db_path(ctx))
        jq.create_queue(name, max_retries=max_retries, retry_delay=retry_delay)
        click.echo(f"Queue '{name}' created.")

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@queue.command(name="delete")
@click.argument("name")
@click.confirmation_option(prompt=f"Are you sure you want to delete this queue and all its jobs?")
@click.pass_context
def queue_delete(ctx: click.Context, name: str) -> None:
    """Delete a queue and all its jobs."""
    try:
        _init_schema(ctx)
        from ..core.queue import JobQueue

        jq = JobQueue(_get_db_path(ctx))
        jq.delete_queue(name)
        click.echo(f"Queue '{name}' deleted.")

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@queue.command(name="jobs")
@click.argument("queue_name")
@click.option("--status", "-s", help="Filter by status (pending, running, completed, failed, dead_letter).")
@click.option("--limit", "-n", default=20, type=int, help="Number of jobs to show.", show_default=True)
@click.pass_context
def queue_jobs(ctx: click.Context, queue_name: str, status: Optional[str], limit: int) -> None:
    """List jobs in a queue."""
    try:
        _init_schema(ctx)
        from ..core.queue import JobQueue
        from ..core.models import JobStatus

        jq = JobQueue(_get_db_path(ctx))
        job_status = JobStatus(status) if status else None
        jobs = jq.list_jobs(queue=queue_name, status=job_status, limit=limit)

        if not jobs:
            click.echo("No jobs found.")
            return

        rows = []
        for j in jobs:
            rows.append([
                str(j.id),
                j.handler_name,
                j.status.value,
                str(j.priority),
                str(j.attempts),
                str(j.max_retries),
                time.ctime(j.created_at),
            ])

        _print_table(
            ["ID", "Handler", "Status", "Priority", "Attempts", "Max Retries", "Created"],
            rows,
        )

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


# --- Dead Letter Commands ---

@cli.group()
@click.pass_context
def dead_letter(ctx: click.Context) -> None:
    """Manage dead-letter jobs."""
    pass


@dead_letter.command(name="list")
@click.option("--queue", "-q", help="Filter by queue name.")
@click.option("--limit", "-n", default=20, type=int, help="Number of jobs to show.", show_default=True)
@click.pass_context
def dead_letter_list(ctx: click.Context, queue: Optional[str], limit: int) -> None:
    """List dead-letter jobs."""
    try:
        _init_schema(ctx)
        from ..core.queue import JobQueue

        jq = JobQueue(_get_db_path(ctx))
        jobs = jq.list_dead_letter_jobs(queue=queue, limit=limit)

        if not jobs:
            click.echo("No dead-letter jobs found.")
            return

        rows = []
        for j in jobs:
            error = (j.error_message or "")[:50]
            rows.append([
                str(j.id),
                j.handler_name,
                j.queue_name,
                str(j.attempts),
                error,
                time.ctime(j.failed_at) if j.failed_at else "N/A",
            ])

        _print_table(
            ["ID", "Handler", "Queue", "Attempts", "Error", "Failed At"],
            rows,
        )

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@dead_letter.command(name="retry")
@click.argument("job_id", type=int)
@click.pass_context
def dead_letter_retry(ctx: click.Context, job_id: int) -> None:
    """Retry a dead-letter job."""
    try:
        _init_schema(ctx)
        from ..core.queue import JobQueue

        jq = JobQueue(_get_db_path(ctx))
        job = jq.retry_dead_letter_job(job_id)
        click.echo(
            f"Job {job_id} retried (handler={job.handler_name}, queue={job.queue_name})"
        )

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@dead_letter.command(name="delete")
@click.argument("job_id", type=int)
@click.confirmation_option(prompt="Are you sure you want to permanently delete this dead-letter job?")
@click.pass_context
def dead_letter_delete(ctx: click.Context, job_id: int) -> None:
    """Permanently delete a dead-letter job."""
    try:
        _init_schema(ctx)
        from ..core.queue import JobQueue

        jq = JobQueue(_get_db_path(ctx))
        jq.delete_dead_letter_job(job_id)
        click.echo(f"Dead-letter job {job_id} deleted.")

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


# --- Cron Commands ---

@cli.group()
@click.pass_context
def cron(ctx: click.Context) -> None:
    """Manage cron schedules."""
    pass


@cron.command(name="list")
@click.pass_context
def cron_list(ctx: click.Context) -> None:
    """List all cron schedules."""
    try:
        _init_schema(ctx)
        from ..core.cron import CronScheduler

        cs = CronScheduler(_get_db_path(ctx))
        schedules = cs.list_schedules()

        if not schedules:
            click.echo("No cron schedules found.")
            return

        rows = []
        for s in schedules:
            next_run = time.ctime(s.next_run_at) if s.next_run_at else "N/A"
            last_run = time.ctime(s.last_run_at) if s.last_run_at else "Never"
            rows.append([
                str(s.id),
                s.name,
                s.cron_expression,
                s.handler_name,
                s.queue_name,
                "enabled" if s.enabled else "disabled",
                next_run,
                last_run,
            ])

        _print_table(
            ["ID", "Name", "Expression", "Handler", "Queue", "Status", "Next Run", "Last Run"],
            rows,
        )

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@cron.command(name="add")
@click.argument("name")
@click.argument("cron_expression")
@click.argument("handler_name")
@click.option("--queue", "-q", default="default", help="Queue to enqueue into.", show_default=True)
@click.option("--payload", "-p", default="{}", help="JSON payload for the job.")
@click.pass_context
def cron_add(
    ctx: click.Context,
    name: str,
    cron_expression: str,
    handler_name: str,
    queue: str,
    payload: str,
) -> None:
    """Add a new cron schedule."""
    try:
        _init_schema(ctx)
        from ..core.cron import CronScheduler

        cs = CronScheduler(_get_db_path(ctx))
        payload_dict = json.loads(payload)
        schedule = cs.add_schedule(
            name=name,
            cron_expression=cron_expression,
            handler_name=handler_name,
            payload=payload_dict,
            queue_name=queue,
        )
        click.echo(
            f"Cron schedule '{name}' added (next_run={time.ctime(schedule.next_run_at)})"
        )

    except json.JSONDecodeError:
        click.echo(f"Error: Invalid JSON payload: {payload}", err=True)
        sys.exit(1)
    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@cron.command(name="remove")
@click.argument("name")
@click.confirmation_option(prompt=f"Are you sure you want to remove this cron schedule?")
@click.pass_context
def cron_remove(ctx: click.Context, name: str) -> None:
    """Remove a cron schedule."""
    try:
        _init_schema(ctx)
        from ..core.cron import CronScheduler

        cs = CronScheduler(_get_db_path(ctx))
        cs.remove_schedule(name)
        click.echo(f"Cron schedule '{name}' removed.")

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@cron.command(name="enable")
@click.argument("name")
@click.pass_context
def cron_enable(ctx: click.Context, name: str) -> None:
    """Enable a cron schedule."""
    try:
        _init_schema(ctx)
        from ..core.cron import CronScheduler

        cs = CronScheduler(_get_db_path(ctx))
        cs.enable_schedule(name)
        click.echo(f"Cron schedule '{name}' enabled.")

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@cron.command(name="disable")
@click.argument("name")
@click.pass_context
def cron_disable(ctx: click.Context, name: str) -> None:
    """Disable a cron schedule."""
    try:
        _init_schema(ctx)
        from ..core.cron import CronScheduler

        cs = CronScheduler(_get_db_path(ctx))
        cs.disable_schedule(name)
        click.echo(f"Cron schedule '{name}' disabled.")

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


# --- Metrics Command ---

@cli.command(name="metrics")
@click.pass_context
def metrics_show(ctx: click.Context) -> None:
    """Show Prometheus metrics."""
    try:
        from ..core.engine import SQLiteWorker

        engine = SQLiteWorker(db_path=_get_db_path(ctx))
        engine.init()

        output = engine.get_metrics()
        if output:
            click.echo(output)
        else:
            click.echo("Metrics are disabled.", err=True)

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


# --- Enqueue Command ---

@cli.command(name="enqueue")
@click.argument("handler_name")
@click.option("--queue", "-q", default="default", help="Queue to enqueue into.", show_default=True)
@click.option("--payload", "-p", default="{}", help="JSON payload for the job.")
@click.option("--priority", default=0, type=int, help="Job priority.", show_default=True)
@click.option("--delay", default=0.0, type=float, help="Delay in seconds before processing.", show_default=True)
@click.pass_context
def enqueue(
    ctx: click.Context,
    handler_name: str,
    queue: str,
    payload: str,
    priority: int,
    delay: float,
) -> None:
    """Enqueue a new job."""
    try:
        from ..core.engine import SQLiteWorker

        engine = SQLiteWorker(db_path=_get_db_path(ctx))
        engine.init()

        payload_dict = json.loads(payload)
        job = engine.enqueue(
            handler_name=handler_name,
            payload=payload_dict,
            queue=queue,
            priority=priority,
            delay=delay,
        )
        click.echo(f"Job enqueued: id={job.id}, handler={handler_name}, queue={queue}")

    except json.JSONDecodeError:
        click.echo(f"Error: Invalid JSON payload: {payload}", err=True)
        sys.exit(1)
    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


# --- Lock Commands ---

@cli.group()
@click.pass_context
def lock(ctx: click.Context) -> None:
    """Manage named locks."""
    pass


@lock.command(name="list")
@click.pass_context
def lock_list(ctx: click.Context) -> None:
    """List all active locks."""
    try:
        _init_schema(ctx)
        import sqlite3

        db_path = _get_db_path(ctx)
        conn = sqlite3.connect(db_path)
        try:
            rows = conn.execute(
                "SELECT name, owner, acquired_at, expires_at FROM sw_locks ORDER BY name"
            ).fetchall()

            if not rows:
                click.echo("No active locks found.")
                return

            table_rows = []
            for row in rows:
                expired = "expired" if row[3] <= time.time() else "active"
                table_rows.append([
                    row[0],
                    row[1],
                    time.ctime(row[2]),
                    time.ctime(row[3]),
                    expired,
                ])

            _print_table(["Name", "Owner", "Acquired", "Expires", "Status"], table_rows)
        finally:
            conn.close()

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@lock.command(name="cleanup")
@click.pass_context
def lock_cleanup(ctx: click.Context) -> None:
    """Remove expired locks."""
    try:
        _init_schema(ctx)
        from ..core.locks import NamedLock

        nl = NamedLock(_get_db_path(ctx))
        count = nl.cleanup_expired()
        click.echo(f"Cleaned up {count} expired lock(s).")

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


# --- Pub/Sub Commands ---

@cli.group()
@click.pass_context
def pubsub(ctx: click.Context) -> None:
    """Manage pub/sub topics."""
    pass


@pubsub.command(name="topics")
@click.pass_context
def pubsub_topics(ctx: click.Context) -> None:
    """List all pub/sub topics."""
    try:
        _init_schema(ctx)
        from ..core.pubsub import PubSub

        ps = PubSub(_get_db_path(ctx))
        topics = ps.list_topics()

        if not topics:
            click.echo("No topics found.")
            return

        for topic in topics:
            count = ps.get_message_count(topic)
            click.echo(f"  {topic} ({count} messages)")

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@pubsub.command(name="publish")
@click.argument("topic")
@click.option("--payload", "-p", default="{}", help="JSON payload.")
@click.option("--ttl", default=None, type=float, help="Time-to-live in seconds.")
@click.pass_context
def pubsub_publish(ctx: click.Context, topic: str, payload: str, ttl: Optional[float]) -> None:
    """Publish a message to a topic."""
    try:
        _init_schema(ctx)
        from ..core.pubsub import PubSub

        ps = PubSub(_get_db_path(ctx))
        payload_dict = json.loads(payload)
        msg_id = ps.publish(topic, payload_dict, ttl=ttl)
        click.echo(f"Message {msg_id} published to topic '{topic}'")

    except json.JSONDecodeError:
        click.echo(f"Error: Invalid JSON payload: {payload}", err=True)
        sys.exit(1)
    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@pubsub.command(name="consume")
@click.argument("topic")
@click.argument("consumer_name")
@click.option("--max", "max_messages", default=10, type=int, help="Max messages to consume.", show_default=True)
@click.pass_context
def pubsub_consume(
    ctx: click.Context,
    topic: str,
    consumer_name: str,
    max_messages: int,
) -> None:
    """Consume messages from a topic."""
    try:
        _init_schema(ctx)
        from ..core.pubsub import PubSub

        ps = PubSub(_get_db_path(ctx))
        # Auto-subscribe if not already subscribed
        ps.subscribe(topic, consumer_name)
        messages = ps.consume(topic, consumer_name, max_messages=max_messages)

        if not messages:
            click.echo("No new messages.")
            return

        for msg in messages:
            click.echo(f"  [{msg.id}] {json.dumps(msg.payload, default=str)}")

        click.echo(f"\nConsumed {len(messages)} message(s)")

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


# --- Chain Commands ---

@cli.group()
@click.pass_context
def chain(ctx: click.Context) -> None:
    """Manage queue chain rules."""
    pass


@chain.command(name="list")
@click.option("--source", "-s", help="Filter by source queue.")
@click.pass_context
def chain_list(ctx: click.Context, source: Optional[str]) -> None:
    """List chain rules."""
    try:
        _init_schema(ctx)
        from ..chain import ChainManager

        cm = ChainManager(_get_db_path(ctx))
        rules = cm.list_rules(source_queue=source)

        if not rules:
            click.echo("No chain rules found.")
            return

        rows = []
        for r in rules:
            rows.append([
                str(r.id),
                r.source_queue,
                r.dest_queue,
                r.dest_handler,
                r.filter_handler or "*",
                time.ctime(r.created_at),
            ])

        _print_table(
            ["ID", "Source Queue", "Dest Queue", "Dest Handler", "Filter", "Created"],
            rows,
        )

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@chain.command(name="add")
@click.argument("source_queue")
@click.argument("dest_queue")
@click.argument("dest_handler")
@click.option("--filter", "filter_handler", help="Filter by handler name.")
@click.option("--payload", "-p", default="{}", help="Payload template JSON.")
@click.pass_context
def chain_add(
    ctx: click.Context,
    source_queue: str,
    dest_queue: str,
    dest_handler: str,
    filter_handler: Optional[str],
    payload: str,
) -> None:
    """Add a chain rule."""
    try:
        _init_schema(ctx)
        from ..chain import ChainManager

        cm = ChainManager(_get_db_path(ctx))
        payload_dict = json.loads(payload)
        rule = cm.add_rule(
            source_queue=source_queue,
            dest_queue=dest_queue,
            dest_handler=dest_handler,
            dest_payload=payload_dict,
            filter_handler=filter_handler,
        )
        click.echo(f"Chain rule {rule.id} added: {source_queue} -> {dest_queue}/{dest_handler}")

    except json.JSONDecodeError:
        click.echo(f"Error: Invalid JSON payload: {payload}", err=True)
        sys.exit(1)
    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


@chain.command(name="remove")
@click.argument("rule_id", type=int)
@click.pass_context
def chain_remove(ctx: click.Context, rule_id: int) -> None:
    """Remove a chain rule."""
    try:
        _init_schema(ctx)
        from ..chain import ChainManager

        cm = ChainManager(_get_db_path(ctx))
        cm.remove_rule(rule_id)
        click.echo(f"Chain rule {rule_id} removed.")

    except Exception as e:
        click.echo(f"Error: {e}", err=True)
        sys.exit(1)


if __name__ == "__main__":
    cli()
