"""Task event emission for distributed audit logging.

Writes lifecycle events (assigned, started, completed, failed, reassigned)
to the TaskEvent model for observability and debugging.
"""

from __future__ import annotations

from logging import Logger
from socket import gaierror
from typing import Any

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from flowvane.core.storage.sqlalchemy.models import TaskEvent
from flowvane.core.utils.credentials import log_public_exception
from flowvane.logger import get_logger

logger = get_logger(__name__)

VALID_EVENT_TYPES = frozenset(
    {
        "task_assigned",
        "task_started",
        "task_completed",
        "task_failed",
        "task_reassigned",
        "task_reconciliation_required",
    }
)


def log_coordination_error(target: Logger, message: str, error: BaseException) -> None:
    """Keep database outages concise and avoid recording SQL or bound values."""
    if isinstance(error, (gaierror, ConnectionError)):
        target.error("%s: %s (errno %s)", message, type(error).__name__, error.errno)
        return
    if isinstance(error, SQLAlchemyError):
        cause = getattr(error, "orig", None)
        state = getattr(cause, "sqlstate", None) or getattr(cause, "pgcode", None)
        target.error("%s: %s (SQLSTATE %s)", message, type(error).__name__, state or "unknown")
        return
    log_public_exception(target, message, error)


def emit_task_event(
    session_factory: sessionmaker,
    task_id: str,
    event_type: str,
    node_id: str | None = None,
    details: dict[str, Any] | None = None,
) -> None:
    """Write a task lifecycle event to the database.

    Best-effort: logs and swallows exceptions so callers are never
    disrupted by event recording failures.
    """
    if not task_id:
        raise ValueError("task_id must not be empty")
    if event_type not in VALID_EVENT_TYPES:
        raise ValueError(
            f"event_type must be one of {sorted(VALID_EVENT_TYPES)}, got '{event_type}'"
        )

    try:
        with session_factory() as session:
            event = TaskEvent(
                task_id=task_id,
                event_type=event_type,
                node_id=node_id,
                details=details or {},
            )
            session.add(event)
            session.commit()
            logger.info(
                "Emitted event %s for task %s on node %s",
                event_type,
                task_id,
                node_id,
            )
    except Exception as exc:
        log_coordination_error(
            logger, f"Failed to emit event {event_type} for task {task_id} on node {node_id}", exc
        )
