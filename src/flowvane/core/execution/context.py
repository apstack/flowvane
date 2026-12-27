"""Verified invocation context carried through orchestration and background runs."""

from __future__ import annotations

from contextvars import ContextVar
from dataclasses import dataclass
from socket import gaierror
from typing import Any, TYPE_CHECKING

from sqlalchemy.exc import (
    DisconnectionError,
    InterfaceError,
    OperationalError,
    PendingRollbackError,
    TimeoutError as PoolTimeout,
)

if TYPE_CHECKING:
    from flowvane.durability.circuit_breaker import CircuitBreakerRegistry
    from flowvane.governance.policy import PolicyEngine


@dataclass(frozen=True)
class ExecutionServices:
    """Session-independent policy and circuit state owned by one application."""

    policy_engine: PolicyEngine
    circuit_breaker_registry: CircuitBreakerRegistry


execution_context: ContextVar[Any] = ContextVar("flowvane_execution_context", default=None)
current_invocation_id: ContextVar[str | None] = ContextVar("flowvane_invocation_id", default=None)


# asyncpg may propagate DNS failures directly during primary replacement.
STORAGE_DISCONNECTS = (
    InterfaceError,
    OperationalError,
    DisconnectionError,
    PendingRollbackError,
    PoolTimeout,
    gaierror,
    ConnectionError,
)


def worker_storage_failure(error: Exception) -> bool:
    """A leased invocation must be recovered on a fresh connection."""
    data = getattr(execution_context.get(), "data", None)
    return (
        isinstance(error, STORAGE_DISCONNECTS)
        and isinstance(data, dict)
        and bool(data.get("worker_token"))
    )
