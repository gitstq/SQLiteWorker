"""
Decorator-based worker discovery for SQLiteWorker.

Provides the @job and @scheduled decorators that allow users to register
job handlers and cron schedules using simple function decorators instead
 of manual registration calls.
"""

from __future__ import annotations

import functools
import logging
from typing import Any, Callable, Dict, List, Optional

logger = logging.getLogger(__name__)

# Global registry for discovered jobs and schedules
_job_registry: List[dict] = []
_schedule_registry: List[dict] = []


def job(
    queue: str = "default",
    name: Optional[str] = None,
    max_retries: Optional[int] = None,
    retry_delay: Optional[float] = None,
    timeout: int = 0,
) -> Callable:
    """Decorator to register a function as a job handler.

    Decorated functions are automatically registered in the global job
    registry and can be loaded into a SQLiteWorker engine using
    load_registered_jobs().

    Args:
        queue: Default queue name for jobs using this handler.
        name: Handler name (defaults to function name).
        max_retries: Default maximum retries for jobs using this handler.
        retry_delay: Default retry delay in seconds.
        timeout: Default timeout in seconds (0 = no timeout).

    Returns:
        A decorator function.

    Example:
        @job(queue="emails", max_retries=5)
        def send_email(payload):
            to = payload["to"]
            subject = payload["subject"]
            # ... send email logic ...
            return {"status": "sent"}
    """
    def decorator(func: Callable[[Dict[str, Any]], Any]) -> Callable[[Dict[str, Any]], Any]:
        handler_name = name or func.__name__

        @functools.wraps(func)
        def wrapper(payload: Dict[str, Any]) -> Any:
            return func(payload)

        # Store metadata on the wrapper
        wrapper._sw_handler_name = handler_name
        wrapper._sw_queue = queue
        wrapper._sw_max_retries = max_retries
        wrapper._sw_retry_delay = retry_delay
        wrapper._sw_timeout = timeout

        # Register in global registry
        registration = {
            "name": handler_name,
            "handler": wrapper,
            "queue": queue,
            "max_retries": max_retries,
            "retry_delay": retry_delay,
            "timeout": timeout,
            "func": func,
        }
        _job_registry.append(registration)
        logger.debug("Registered job handler via decorator: %s (queue=%s)", handler_name, queue)

        return wrapper

    return decorator


def scheduled(
    cron_expression: str,
    name: Optional[str] = None,
    queue: str = "default",
    payload: Optional[Dict[str, Any]] = None,
) -> Callable:
    """Decorator to register a function as a cron-scheduled job.

    Decorated functions are automatically registered in the global
    schedule registry and can be loaded into a SQLiteWorker engine
    using load_registered_schedules().

    Args:
        cron_expression: Cron expression defining the schedule.
        name: Schedule name (defaults to function name).
        queue: Queue to enqueue the periodic job into.
        payload: Payload for the periodic job.

    Returns:
        A decorator function.

    Example:
        @scheduled(cron_expression="*/5 * * * *", name="cleanup")
        def cleanup_task(payload):
            # ... cleanup logic ...
            pass
    """
    def decorator(func: Callable[[Dict[str, Any]], Any]) -> Callable[[Dict[str, Any]], Any]:
        schedule_name = name or func.__name__
        handler_name = func.__name__

        @functools.wraps(func)
        def wrapper(payload: Dict[str, Any]) -> Any:
            return func(payload)

        # Store metadata on the wrapper
        wrapper._sw_schedule_name = schedule_name
        wrapper._sw_cron_expression = cron_expression
        wrapper._sw_handler_name = handler_name
        wrapper._sw_queue = queue
        wrapper._sw_payload = payload

        # Register in global registry
        registration = {
            "name": schedule_name,
            "cron_expression": cron_expression,
            "handler_name": handler_name,
            "handler": wrapper,
            "queue": queue,
            "payload": payload,
            "func": func,
        }
        _schedule_registry.append(registration)
        logger.debug(
            "Registered cron schedule via decorator: %s (%s)",
            schedule_name,
            cron_expression,
        )

        return wrapper

    return decorator


def get_registered_jobs() -> List[dict]:
    """Get all jobs registered via the @job decorator.

    Returns:
        A list of registration dicts, each containing 'name', 'handler',
        'queue', 'max_retries', 'retry_delay', 'timeout', and 'func'.
    """
    return list(_job_registry)


def get_registered_schedules() -> List[dict]:
    """Get all schedules registered via the @scheduled decorator.

    Returns:
        A list of registration dicts, each containing 'name',
        'cron_expression', 'handler_name', 'handler', 'queue', 'payload',
        and 'func'.
    """
    return list(_schedule_registry)


def clear_registries() -> None:
    """Clear all registered jobs and schedules.

    This is primarily useful for testing.
    """
    _job_registry.clear()
    _schedule_registry.clear()


def load_registered_jobs(engine) -> int:
    """Load all @job-decorated handlers into a SQLiteWorker engine.

    Registers each discovered handler with the engine and returns
    the count of loaded handlers.

    Args:
        engine: A SQLiteWorker engine instance.

    Returns:
        The number of handlers loaded.
    """
    count = 0
    for registration in _job_registry:
        engine.register_handler(registration["name"], registration["handler"])
        count += 1
    logger.info("Loaded %d registered job handlers into engine", count)
    return count


def load_registered_schedules(engine) -> int:
    """Load all @scheduled-decorated schedules into a SQLiteWorker engine.

    Registers each discovered handler and adds its cron schedule to the
    engine. Returns the count of loaded schedules.

    Args:
        engine: A SQLiteWorker engine instance.

    Returns:
        The number of schedules loaded.
    """
    count = 0
    for registration in _schedule_registry:
        # Register the handler
        engine.register_handler(registration["handler_name"], registration["handler"])
        # Add the cron schedule
        engine.add_cron(
            name=registration["name"],
            cron_expression=registration["cron_expression"],
            handler_name=registration["handler_name"],
            payload=registration["payload"],
            queue_name=registration["queue"],
        )
        count += 1
    logger.info("Loaded %d registered cron schedules into engine", count)
    return count
