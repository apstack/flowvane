"""Explicit run lifecycle and immutable, sanitized graph definition snapshots."""

from __future__ import annotations

import hashlib
import json
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, cast

from apcore_kit.core.errors import ModuleError
from sqlalchemy import exists, select, update
from sqlalchemy.engine import CursorResult
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session
from sqlalchemy_session_proxy import SqlalchemySessionProxy

from flowvane.core.types import TaskStatus
from flowvane.core.storage.sqlalchemy.models import (
    ExecutionAttempt,
    TaskDispatch,
    TaskLease,
    TaskModel,
    WorkflowRun,
)
from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository
from flowvane.core.utils.credentials import redact_public_data

REQUIRED_OUTPUT_IDS_SCHEMA = {
    "type": "array",
    "minItems": 1,
    "items": {"type": "string", "minLength": 1},
    "description": "Task IDs whose successful output determines the Run outcome.",
}


TERMINAL_RUN_STATUSES = frozenset({"completed", "failed", "cancelled", "reconciliation_required"})


def summarize_run(tasks: list[TaskModel], required_output_ids: list[str] | None = None) -> str:
    """Summarize all nodes, including children of a completed structural root."""
    if any((task.error_info or {}).get("delivery_state") == "unknown" for task in tasks):
        return "reconciliation_required"
    if any(task.status == "pending" and task.started_at is not None for task in tasks):
        return "reconciliation_required"
    statuses = {task.status for task in tasks}
    if required_output_ids is not None:
        if not all(TaskStatus.is_terminal(task.status) for task in tasks):
            return "accepted"
        if "cancelled" in statuses:
            return "cancelled"
        return "completed" if _required_outputs_completed(tasks, required_output_ids) else "failed"
    if "in_progress" in statuses:
        return "reconciliation_required"
    if statuses & {TaskStatus.FAILED, TaskStatus.BLOCKED}:
        return "failed"
    if "cancelled" in statuses:
        return "cancelled"
    if statuses == {"completed"}:
        return "completed"
    return "accepted"


def _required_outputs_completed(tasks: list[TaskModel], output_ids: list[str]) -> bool:
    by_id = {task.id: task for task in tasks}
    pending = list(output_ids)
    visited: set[str] = set()
    while pending:
        task_id = pending.pop()
        if task_id in visited:
            continue
        visited.add(task_id)
        task = by_id.get(task_id)
        if task is None or task.status != TaskStatus.COMPLETED:
            return False
        for edge in task.dependencies or []:
            if isinstance(edge, str):
                pending.append(edge)
            elif edge.get("required", True):
                pending.append(edge["id"])
    return True


def validate_required_output_ids(value: Any) -> list[str] | None:
    if value is None:
        return None
    if (
        not isinstance(value, list)
        or not value
        or any(not isinstance(identifier, str) or not identifier.strip() for identifier in value)
    ):
        raise ModuleError(code="INVALID_INPUT", message="required_output_ids must contain task IDs")
    return sorted(set(value))


def _check_accepted_outputs(run: WorkflowRun, requested: list[str] | None) -> None:
    if requested is not None and run.definition_snapshot.get("required_output_ids") != requested:
        raise ModuleError(
            code="INVALID_INPUT", message="Run already accepted with different required outputs"
        )


def _validate_output_graph(root: TaskModel, tasks: list[TaskModel], output_ids: list[str]) -> None:
    from flowvane.core.validator.dependency_validator import detect_circular_dependencies

    members = {task.id for task in tasks}
    if not set(output_ids) <= members:
        raise ModuleError(code="INVALID_INPUT", message="Required outputs must belong to the run")
    children: dict[str | None, list[str]] = defaultdict(list)
    for task in tasks:
        if task.user_id != root.user_id or task.run_id not in (None, root.id):
            raise ModuleError(code="INVALID_INPUT", message="Task belongs to another owner or Run")
        children[task.parent_id].append(task.id)
    reachable = {root.id}
    pending = [root.id]
    while pending:
        descendants = children[pending.pop()]
        pending.extend(descendants)
        reachable.update(descendants)
    if reachable != members:
        raise ModuleError(code="INVALID_INPUT", message="Run has an inconsistent task tree")
    for task in tasks:
        for edge in task.dependencies or []:
            source = edge.get("id") if isinstance(edge, dict) else edge
            if not isinstance(source, str) or source not in members:
                raise ModuleError(
                    code="INVALID_INPUT", message="Dependencies must belong to the run"
                )
            if isinstance(edge, dict) and (
                not isinstance(edge.get("required", True), bool)
                or ("wait_for" in edge and edge["wait_for"] != "terminal")
            ):
                raise ModuleError(code="INVALID_INPUT", message="Invalid dependency condition")
    try:
        detect_circular_dependencies(tasks)
    except ValueError as error:
        raise ModuleError(
            code="INVALID_INPUT", message="Run dependencies contain a cycle"
        ) from error


def snapshot_run_definition(
    tasks: list[TaskModel], required_output_ids: list[str] | None = None
) -> dict[str, Any]:
    """Build the same sanitized executable snapshot for async admission and recovery."""
    fields = (
        "id",
        "name",
        "parent_id",
        "dependencies",
        "inputs",
        "params",
        "priority",
        "origin_type",
        "original_task_id",
        "source_task_id",
        "result_snapshot_hash",
        "schemas",
        "budget_scope_id",
        "token_budget",
        "cost_policy",
        "estimated_cost_usd",
        "max_attempts",
        "backoff_strategy",
        "backoff_base_seconds",
        "placement_constraints",
    )
    snapshot = {
        "version": 1,
        "tasks": [
            redact_public_data({field: getattr(task, field, None) for field in fields})
            for task in sorted(tasks, key=lambda row: row.id)
        ],
    }
    if required_output_ids is not None:
        snapshot.update(version=2, required_output_ids=required_output_ids)
    return json.loads(json.dumps(snapshot, default=str, allow_nan=False))


def new_run_record(
    root: TaskModel,
    tasks: list[TaskModel],
    *,
    retry_of_run_id: str | None = None,
    required_output_ids: list[str] | None = None,
) -> WorkflowRun:
    """Construct a snapshot record; callers bind nodes and own the transaction."""
    snapshot = snapshot_run_definition(tasks, required_output_ids)
    serialized = json.dumps(snapshot, sort_keys=True, separators=(",", ":"), allow_nan=False)
    status = summarize_run(tasks, required_output_ids)
    return WorkflowRun(
        id=root.id,
        root_task_id=root.id,
        user_id=root.user_id,
        status=status,
        definition_snapshot=snapshot,
        definition_hash=hashlib.sha256(serialized.encode()).hexdigest(),
        retry_of_run_id=retry_of_run_id,
        completed_at=datetime.now(timezone.utc) if status in TERMINAL_RUN_STATUSES else None,
    )


class RunService:
    """Bind existing node records to one run without rewriting historical execution."""

    def __init__(self, session: Session | AsyncSession) -> None:
        self.database = SqlalchemySessionProxy(session)
        self.repository = TaskRepository(session)

    def _ownership_conditions(self, run_id: str) -> list[Any]:
        from flowvane.core.execution.context import execution_context

        context = execution_context.get()
        data = getattr(context, "data", {})
        now = datetime.now(timezone.utc)
        if data.get("dispatch_task_id") == run_id:
            return [
                exists(
                    select(TaskDispatch.task_id).where(
                        TaskDispatch.task_id == run_id,
                        TaskDispatch.owner_token == data.get("dispatch_token"),
                        TaskDispatch.lease_expires_at > now,
                    )
                )
            ]
        if data.get("worker_root_id") == run_id:
            return [
                exists(
                    select(TaskLease.task_id).where(
                        TaskLease.task_id == run_id,
                        TaskLease.lease_token == data.get("worker_token"),
                        TaskLease.expires_at > now,
                    )
                )
            ]
        return []

    async def ensure_run(
        self,
        root_task_id: str,
        *,
        retry_of_run_id: str | None = None,
        commit: bool = True,
        required_output_ids: list[str] | None = None,
    ) -> WorkflowRun:
        """Create a snapshot once; commit=False joins the caller's creation transaction."""
        outputs = validate_required_output_ids(required_output_ids)
        try:
            run = await self._ensure_run_locked(root_task_id, retry_of_run_id, outputs)
            if commit:
                await self.database.commit()
            return run
        except BaseException:
            if commit:
                await self.database.rollback()
            raise

    async def _ensure_run_locked(
        self, root_task_id: str, retry_of_run_id: str | None, required_output_ids: list[str] | None
    ) -> WorkflowRun:
        await self.database.execute(
            update(TaskModel)
            .where(TaskModel.id == root_task_id)
            .values(id=TaskModel.id, updated_at=TaskModel.updated_at)
        )
        existing = (
            await self.database.execute(select(WorkflowRun).where(WorkflowRun.id == root_task_id))
        ).scalar_one_or_none()
        if existing is not None:
            _check_accepted_outputs(existing, required_output_ids)
            return existing
        root = await self.repository.get_task_by_id(root_task_id)
        if root is None or root.parent_id is not None:
            raise ModuleError(code="INVALID_INPUT", message="A run requires an existing root task")
        tasks = await self._lock_run_tasks(root)
        if required_output_ids is not None:
            _validate_output_graph(root, tasks, required_output_ids)
        run = new_run_record(
            root, tasks, retry_of_run_id=retry_of_run_id, required_output_ids=required_output_ids
        )
        if run.status == "accepted" and await self._has_invocations(tasks):
            run.status = "reconciliation_required"
            run.completed_at = datetime.now(timezone.utc)
        self.database.add(run)
        await self.database.flush()
        # Enrollment adds provenance to frozen rows without editing their business history.
        await self.database.execute(
            update(TaskModel)
            .where(TaskModel.id.in_([task.id for task in tasks]), TaskModel.run_id.is_(None))
            .values(run_id=run.id)
            .execution_options(synchronize_session="fetch")
        )
        return run

    async def _lock_run_tasks(self, root: TaskModel) -> list[TaskModel]:
        """Freeze descendants and include nodes added while acquiring their locks."""
        locked: set[str] = set()
        tasks = await self.repository.get_all_tasks_in_tree(root)
        while True:
            identifiers = {task.id for task in tasks}
            await self.repository.lock_tasks(sorted(identifiers - locked))
            locked.update(identifiers)
            for task in tasks:
                await self.database.refresh(task)
            tasks = await self.repository.get_all_tasks_in_tree(root)
            if all(task.id in locked for task in tasks):
                return tasks

    async def _has_invocations(self, tasks: list[TaskModel]) -> bool:
        identifier = (
            await self.database.execute(
                select(ExecutionAttempt.id)
                .where(ExecutionAttempt.task_id.in_([task.id for task in tasks]))
                .limit(1)
            )
        ).scalar_one_or_none()
        return identifier is not None

    async def start_run(
        self, root_task_id: str, *, required_output_ids: list[str] | None = None
    ) -> WorkflowRun:
        """Atomically claim an accepted run; a terminal run requires a derived new run."""
        run = await self.ensure_run(root_task_id, required_output_ids=required_output_ids)
        if run.status != "accepted":
            raise ModuleError(
                code="RUN_NOT_EXECUTABLE",
                message="This run has already started or ended; create a new run to retry",
            )
        root = await self.repository.get_task_by_id(root_task_id)
        assert root is not None
        tasks = await self.repository.get_all_tasks_in_tree(root)
        if await self._has_invocations(tasks):
            await self.finish_run(run.id, "reconciliation_required")
            raise ModuleError(
                code="RUN_NOT_EXECUTABLE",
                message="This tree already has execution history; reconcile it before retrying",
            )
        snapshot = snapshot_run_definition(
            tasks, run.definition_snapshot.get("required_output_ids")
        )
        serialized = json.dumps(snapshot, sort_keys=True, separators=(",", ":"), allow_nan=False)
        if hashlib.sha256(serialized.encode()).hexdigest() != run.definition_hash:
            raise ModuleError(
                code="RUN_DEFINITION_CHANGED", message="Accepted run definition changed"
            )
        changed = await self.database.execute(
            update(WorkflowRun)
            .where(
                WorkflowRun.id == run.id,
                WorkflowRun.status == "accepted",
                *self._ownership_conditions(run.id),
            )
            .values(status="running", started_at=datetime.now(timezone.utc))
        )
        await self.database.commit()
        if not cast(CursorResult, changed).rowcount:
            raise ModuleError(
                code="RUN_NOT_EXECUTABLE",
                message=("This run has already started or ended; create a new run to retry"),
            )
        await self.database.refresh(run)
        return run

    async def finish_run(self, run_id: str, status: str) -> None:
        """Finalize only an active run; completed history is never reset."""
        if status not in TERMINAL_RUN_STATUSES:
            raise ValueError("A finished run requires a terminal status")
        dispatch = update(TaskDispatch).where(
            TaskDispatch.task_id == run_id, TaskDispatch.state != "finished"
        )
        if status == "cancelled":
            # Match recovery's lock order so confirmed cancellation fences a
            # concurrent pickup or lease recovery before changing the Run.
            await self.database.execute(dispatch.values(state=TaskDispatch.state))
        changed = await self.database.execute(
            update(WorkflowRun)
            .where(
                WorkflowRun.id == run_id,
                WorkflowRun.status.in_(["accepted", "running"]),
                *self._ownership_conditions(run_id),
            )
            .values(status=status, completed_at=datetime.now(timezone.utc))
        )
        if status == "cancelled" and cast(CursorResult, changed).rowcount:
            await self.database.execute(
                dispatch.values(state="finished", owner_token=None, lease_expires_at=None)
            )
        await self.database.commit()

    async def finish_from_tasks(self, root_task_id: str) -> str:
        root = await self.repository.get_task_by_id(root_task_id)
        if root is None:
            raise ValueError("Run root no longer exists")
        tasks = await self.repository.get_all_tasks_in_tree(root)
        run = await self.database.get(WorkflowRun, root_task_id, populate_existing=True)
        if run is not None and run.status in TERMINAL_RUN_STATUSES:
            return str(run.status)
        output_ids = run.definition_snapshot.get("required_output_ids") if run else None
        status = summarize_run(tasks, output_ids)
        if status == "accepted":
            status = "reconciliation_required"
        await self.finish_run(root_task_id, status)
        return status
