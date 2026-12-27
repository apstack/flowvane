"""Verified invocation context carried through orchestration and background runs."""

from __future__ import annotations

from contextvars import ContextVar
from dataclasses import dataclass
from typing import Any, TYPE_CHECKING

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
