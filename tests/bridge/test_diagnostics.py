"""Read-only orchestration diagnostics via the governed APCore executor."""

from typing import Any
from collections.abc import Iterator

import pytest
from apcore_kit.core import Context, Identity
from apcore_kit.core.errors import ModuleError
from sqlalchemy import select
from sqlalchemy.orm import Session

from flowvane.app import FlowVaneApp, create_app
from flowvane.bridge.governance import create_governed_executor
from flowvane.core.storage.sqlalchemy.models import TaskModel, WorkflowRun


@pytest.fixture
def application() -> Iterator[FlowVaneApp]:
    app = create_app("sqlite:///:memory:", namespace="demo")
    assert isinstance(app.session, Session)
    with app.session:
        yield app


def caller(name: str, admin: bool = False) -> Context[Any]:
    return Context.create(
        identity=Identity(id=name, type="user", roles=("flowvane.admin",) if admin else ())
    )


@pytest.mark.asyncio
async def test_plan_and_explain_are_authorized_read_only(application: FlowVaneApp) -> None:
    executor = create_governed_executor(application.registry, audit_disabled=True)
    context = caller("owner")
    tasks = [
        {"name": "root", "id": "root", "inputs": {"note": "private"}},
        {"name": "child", "id": "child", "parent_id": "root", "dependencies": ["root"]},
    ]
    await executor.call_async("demo.task.create_tree", {"tasks": tasks}, context=context)
    inputs = {"task_id": "root"}
    assert (await executor.call_async("demo.run.validate", inputs, context=context))["valid"]
    plan = await executor.call_async("demo.run.plan", inputs, context=context)
    assert plan["batches"] == [["root"], ["child"]]
    assert "private" not in str(plan)
    info = await executor.call_async("demo.task.explain", {"task_id": "child"}, context=context)
    assert info["blocked_by"] == [{"task_id": "root", "reason": "DEPENDENCY_PENDING"}]
    assert not info["runnable"]
    assert isinstance(application.session, Session)
    assert application.session.scalar(select(WorkflowRun.id)) is None
    for action in ("task.explain", "run.validate", "run.plan"):
        with pytest.raises(ModuleError, match="another identity"):
            await executor.call_async(f"demo.{action}", inputs, context=caller("foreign"))
    with pytest.raises(ModuleError, match="Required outputs"):
        await executor.call_async(
            "demo.run.validate", {**inputs, "required_output_ids": ["missing"]}, context=context
        )


@pytest.mark.asyncio
async def test_diagnose_and_governed_observers(application: FlowVaneApp) -> None:
    executor = create_governed_executor(application.registry, audit_disabled=True)
    context = caller("owner")
    task = await executor.call_async("demo.task.create", {"name": "root"}, context=context)
    await executor.call_async("demo.task.submit", {"task_id": task["id"]}, context=context)
    inputs = {"run_id": task["id"]}
    info = await executor.call_async("demo.run.diagnose", inputs, context=context)
    assert info["status"] == "accepted" and info["failures"] == []
    with pytest.raises(ModuleError):
        await executor.call_async("demo.run.diagnose", inputs, context=caller("foreign"))
    assert application.metrics.get_call_counts("demo.run.diagnose") == (2, 1)
    assert len(application.error_history) == 1
    assert "demo.run.diagnose" in application.metrics.export_prometheus()
    task_input = {"task_id": task["id"]}
    ready = await executor.call_async("demo.task.explain", task_input, context=context)
    assert ready["runnable"] and not ready["requires_submission"]
    assert isinstance(application.session, Session)
    run = application.session.get(WorkflowRun, task["id"])
    assert run is not None
    run.status = "reconciliation_required"
    application.session.commit()
    stopped = await executor.call_async("demo.task.explain", task_input, context=context)
    assert not stopped["runnable"]
    diagnosis = await executor.call_async("demo.run.diagnose", inputs, context=context)
    assert diagnosis["reconciliation_required"]


@pytest.mark.asyncio
async def test_diagnose_only_returns_failure_codes(application: FlowVaneApp) -> None:
    from flowvane.core.execution.runs import RunService

    assert isinstance(application.session, Session)
    task = TaskModel.create(
        {
            "id": "uncertain",
            "user_id": "owner",
            "name": "request",
            "status": "failed",
            "error": "private provider response",
            "error_info": {"code": "DELIVERY_UNCONFIRMED", "delivery_state": "unknown"},
        }
    )
    application.session.add(task)
    application.session.commit()
    run = await RunService(application.session).ensure_run(task.id)
    executor = create_governed_executor(application.registry, audit_disabled=True)
    diagnosis = await executor.call_async(
        "demo.run.diagnose", {"run_id": run.id}, context=caller("owner")
    )
    assert diagnosis["reconciliation_required"]
    assert diagnosis["failures"] == [
        {"task_id": task.id, "status": "failed", "code": "DELIVERY_UNCONFIRMED"}
    ]
    assert "private" not in str(diagnosis)


@pytest.mark.asyncio
async def test_cluster_visibility_and_executor_contract(application: FlowVaneApp) -> None:
    executor = create_governed_executor(application.registry, audit_disabled=True)
    with pytest.raises(ModuleError, match="administrator"):
        await executor.call_async("demo.cluster.status", {}, context=caller("owner"))
    info = await executor.call_async("demo.cluster.status", {}, context=caller("ops", True))
    assert not info["leader_active"] and info["active_leases"] == 0
    result = await executor.call_async(
        "demo.executor.capabilities", {"executor_id": "rest_executor"}, context=caller("owner")
    )
    assert result["module_id"] == "demo.rest_executor"
    assert isinstance(result["cancellation_hook"], bool)
    with pytest.raises(ModuleError):
        await executor.call_async(
            "demo.executor.capabilities", {"executor_id": "task.create"}, context=caller("owner")
        )
