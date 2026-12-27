"""Read-only workflow inspection. No task payloads, provider errors or lease tokens."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from apcore_kit.core import ModuleAnnotations, Registry
from apcore_kit.core.errors import ModuleError
from sqlalchemy import func, select

from flowvane.bridge.access import (
    authorize_capability,
    authorize_task_inputs,
    is_administrator,
    module_namespace,
    task_owner,
)
from flowvane.bridge.errors import invalid_input_error, not_found_error
from flowvane.bridge.execution_modules import _get_run
from flowvane.core.execution.runs import (
    REQUIRED_OUTPUT_IDS_SCHEMA,
    TERMINAL_RUN_STATUSES,
    validate_required_output_ids,
    validate_run_graph,
)
from flowvane.core.storage.sqlalchemy.models import (
    ClusterLeader,
    DistributedNode,
    TaskLease,
    TaskModel,
    WorkflowRun,
)
from flowvane.core.execution.planner import dependency_blockers

_READ = ModuleAnnotations(readonly=True, idempotent=True, open_world=False)
_ID = {"type": "string", "minLength": 1, "maxLength": 255}
_BOOL = {"type": "boolean"}
_COUNT = {"type": "integer", "minimum": 0}


def _schema(**fields: Any) -> dict[str, Any]:
    return {"type": "object", "properties": fields, "required": list(fields)}


def _identifier(inputs: dict[str, Any], key: str) -> str:
    value = inputs.get(key)
    if not isinstance(value, str) or not value.strip() or len(value) > 255:
        raise invalid_input_error(f"{key} must be a non-empty identifier of up to 255 characters")
    return value


class GraphInspection:
    annotations = _READ
    input_schema = {
        "type": "object",
        "required": ["task_id"],
        "properties": {"task_id": _ID, "required_output_ids": REQUIRED_OUTPUT_IDS_SCHEMA},
    }

    def __init__(self, repository: Any, *, plan: bool) -> None:
        self._repo = repository
        self.action = "run.plan" if plan else "run.validate"
        self.module_id = f"flowvane.{self.action}"
        self.description = (
            "Preview priority batches in a saved root's DAG. Does not submit, reserve or execute."
            if plan
            else "Check a saved root's structure, dependency closure and output IDs without submitting."
        )
        self.output_schema = _schema(valid=_BOOL, task_count=_COUNT)
        if plan:
            self.output_schema["properties"]["batches"] = {
                "type": "array",
                "items": {"type": "array", "items": _ID},
            }
            self.output_schema["required"].append("batches")

    async def execute(self, inputs: dict[str, Any], context: Any = None) -> dict[str, Any]:
        identifier = _identifier(inputs, "task_id")
        await authorize_task_inputs(
            self._repo, inputs, context, self.action, module_id=self.module_id
        )
        root = await self._repo.get_task_by_id(identifier)
        if root is None:
            raise not_found_error("Task not found")
        if root.parent_id is not None:
            raise invalid_input_error("Provide a structural root task")
        tasks = await self._repo.get_all_tasks_in_tree(root)
        outputs = validate_required_output_ids(inputs.get("required_output_ids"))
        batches = validate_run_graph(root, tasks, outputs)
        result: dict[str, Any] = {"valid": True, "task_count": len(tasks)}
        if self.action == "run.plan":
            result["batches"] = batches
        return result


class TaskExplainModule:
    description = "Explain task state, unmet dependencies and whether a draft needs submission. Readiness excludes resource limits and authorization."
    annotations = _READ
    module_id = "flowvane.task.explain"
    input_schema = _schema(task_id=_ID)
    output_schema = _schema(
        task_id=_ID,
        status=_ID,
        runnable=_BOOL,
        requires_submission=_BOOL,
        blocked_by={"type": "array", "items": _schema(task_id=_ID, reason=_ID)},
    )

    def __init__(self, repository: Any) -> None:
        self._repo = repository

    async def execute(self, inputs: dict[str, Any], context: Any = None) -> dict[str, Any]:
        identifier = _identifier(inputs, "task_id")
        await authorize_task_inputs(
            self._repo, inputs, context, "task.explain", module_id=self.module_id
        )
        task = await self._repo.get_task_by_id(identifier)
        if task is None:
            raise not_found_error("Task not found")
        root = await self._repo.get_root_task(task)
        draft = bool(
            root.requires_submission
            and not root.run_id
            and not root.schedule_type
            and root.status == "pending"
            and not root.cancel_requested_at
        )
        blockers = await self._blockers(task)
        ready = task.status == "pending" and not blockers and not draft and not root.schedule_type
        if ready and root.run_id:
            run = await self._repo.db.get(WorkflowRun, root.run_id)
            ready = run is not None and run.status not in TERMINAL_RUN_STATUSES
        return {
            "task_id": identifier,
            "status": task.status,
            "requires_submission": draft,
            "runnable": bool(
                ready and not task.cancel_requested_at and not root.cancel_requested_at
            ),
            "blocked_by": blockers,
        }

    async def _blockers(self, task: TaskModel) -> list[dict[str, str]]:
        sources = await self._repo.get_run_dependency_sources(task)
        return [
            {"task_id": identifier, "reason": f"DEPENDENCY_{state.upper()}"}
            for identifier, state in dependency_blockers(task, sources)
        ]


class RunDiagnoseModule:
    description = "Summarize failed, blocked and uncertain tasks without returning business data. Unknown outcomes require receipt verification."
    annotations = _READ
    module_id = "flowvane.run.diagnose"
    input_schema = _schema(run_id=_ID)
    output_schema = _schema(
        run_id=_ID,
        status=_ID,
        reconciliation_required=_BOOL,
        failures={"type": "array", "items": _schema(task_id=_ID, status=_ID, code=_ID)},
    )

    def __init__(self, repository: Any) -> None:
        self._repo = repository

    async def execute(self, inputs: dict[str, Any], context: Any = None) -> dict[str, Any]:
        identifier = _identifier(inputs, "run_id")
        await authorize_task_inputs(
            self._repo, inputs, context, "run.diagnose", module_id=self.module_id
        )
        run = await _get_run(self._repo, identifier, context)
        rows = await self._repo.db.execute(
            select(TaskModel.id, TaskModel.status, TaskModel.error_info)
            .where(TaskModel.run_id == run.id, TaskModel.user_id == run.user_id)
            .order_by(TaskModel.id)
        )
        failures = []
        uncertain = run.status == "reconciliation_required"
        for task_id, status, info in rows:
            unknown = (info or {}).get("delivery_state") == "unknown"
            uncertain |= unknown
            if unknown or status in {"failed", "blocked", "cancelled"}:
                failures.append(
                    {
                        "task_id": task_id,
                        "status": status,
                        "code": (info or {}).get("code") or status.upper(),
                    }
                )
        return {
            "run_id": identifier,
            "status": run.status,
            "failures": failures,
            "reconciliation_required": uncertain,
        }


class ClusterStatusModule:
    description = "Read aggregate node health and live lease counts. Requires administrator access."
    annotations = _READ
    module_id = "flowvane.cluster.status"
    input_schema = {"type": "object", "properties": {}}
    output_schema = _schema(
        leader_active=_BOOL, active_leases=_COUNT, healthy=_COUNT, stale=_COUNT, dead=_COUNT
    )

    def __init__(self, repository: Any) -> None:
        self._repo = repository

    async def execute(self, inputs: dict[str, Any], context: Any = None) -> dict[str, Any]:
        authorize_capability(self.module_id, context, inputs=inputs)
        if task_owner(context) is not None and not is_administrator(context):
            raise ModuleError(code="ACL_DENIED", message="Cluster status requires an administrator")
        now = datetime.now(timezone.utc)
        nodes = await self._repo.db.execute(
            select(DistributedNode.status, func.count()).group_by(DistributedNode.status)
        )
        counts = dict(nodes.all())
        leases = await self._repo.db.execute(
            select(func.count()).select_from(TaskLease).where(TaskLease.expires_at > now)
        )
        leader = await self._repo.db.execute(
            select(ClusterLeader.node_id).where(ClusterLeader.expires_at > now)
        )
        return {
            "leader_active": leader.first() is not None,
            "active_leases": leases.scalar_one(),
            **{status: counts.get(status, 0) for status in ("healthy", "stale", "dead")},
        }


class ExecutorCapabilitiesModule:
    description = "Inspect one available executor's declared contract and implemented hooks. Hook presence does not guarantee cancellation or recovery."
    annotations = _READ
    module_id = "flowvane.executor.capabilities"
    input_schema = _schema(executor_id=_ID)
    output_schema = _schema(
        module_id=_ID,
        result_format=_ID,
        schema_fallback=_BOOL,
        cancellation_hook=_BOOL,
        checkpoint_hook=_BOOL,
        idempotent=_BOOL,
    )

    def __init__(self, registry: Registry) -> None:
        self._registry = registry

    async def execute(self, inputs: dict[str, Any], context: Any = None) -> dict[str, Any]:
        authorize_capability(self.module_id, context, inputs=inputs)
        identifier = _identifier(inputs, "executor_id")
        target = f"{module_namespace(self,'executor.capabilities')}.{identifier}"
        authorize_capability(target, context)
        definition = self._registry.get_definition(target)
        metadata = getattr(definition, "metadata", {}) or {}
        if metadata.get("executor_id") != identifier:
            raise not_found_error("Executor not found")
        return {
            "module_id": target,
            "result_format": metadata["executor_result_format"],
            "schema_fallback": metadata["schema_fallback"],
            "cancellation_hook": metadata["cancellation_hook"],
            "checkpoint_hook": metadata["checkpoint_hook"],
            "idempotent": bool(
                getattr(getattr(definition, "annotations", None), "idempotent", False)
            ),
        }
