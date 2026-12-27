"""Read-only orchestration diagnostics via the governed APCore executor."""

from typing import Any
from datetime import datetime, timezone, timedelta
from collections.abc import Iterator

import pytest
from apcore_kit.core import Context, Identity
from apcore_kit.core.errors import ModuleError
from sqlalchemy import select
from sqlalchemy.orm import Session

from flowvane.app import FlowVaneApp, create_app
from flowvane.bridge.governance import create_governed_executor
from flowvane.core.storage.sqlalchemy.models import (
    ClusterLeader,
    DistributedNode,
    TaskLease,
    TaskEvent,
    TaskModel,
    WorkflowRun,
)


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


def _seed_cluster(session: Session) -> None:
    now = datetime.now(timezone.utc)
    session.add_all(
        [
            DistributedNode(node_id="alpha", executor_types=[], status="healthy", heartbeat_at=now),
            DistributedNode(
                node_id="beta",
                executor_types=[],
                status="healthy",
                heartbeat_at=now - timedelta(hours=1),
            ),
            TaskModel(id="load", name="test"),
            TaskModel(id="other", name="test"),
        ]
    )
    session.commit()
    _seed_worker_history(session, now)


def _seed_worker_history(session: Session, now: datetime) -> None:
    session.add_all(
        [
            ClusterLeader(
                node_id="alpha",
                lease_token="private-leader",
                expires_at=now + timedelta(seconds=30),
            ),
            TaskLease(
                task_id="load",
                node_id="alpha",
                lease_token="private-worker",
                expires_at=now + timedelta(seconds=10),
            ),
            TaskLease(
                task_id="other",
                node_id="beta",
                lease_token="private-expired",
                expires_at=now - timedelta(seconds=1),
            ),
            TaskEvent(
                task_id="load",
                event_type="task_started",
                node_id="alpha",
                details={"error": "private payload"},
            ),
            TaskEvent(task_id="other", event_type="task_started", node_id="beta"),
            TaskEvent(task_id="other", event_type="task_failed", node_id="beta"),
            TaskEvent(
                task_id="other",
                event_type="task_completed",
                node_id="alpha",
                timestamp=now - timedelta(minutes=10),
            ),
        ]
    )
    session.commit()


@pytest.mark.asyncio
async def test_cluster_snapshot_correlates_workers_without_business_details(
    application: FlowVaneApp,
) -> None:
    session = application.session
    assert isinstance(session, Session)
    _seed_cluster(session)
    executor = create_governed_executor(application.registry, audit_disabled=True)
    info = await executor.call_async(
        "demo.cluster.status", {"task_id": "load"}, context=caller("ops", True)
    )
    assert info["leader_node_id"] == "alpha"
    assert info["healthy"] == info["dead"] == 1
    assert info["active_leases"] == info["expired_leases"] == 1
    assert info["nodes"][0]["active_leases"] == 1
    assert info["nodes"][1]["heartbeat_age_seconds"] >= 3600
    assert info["nodes"][0]["events_last_5m"] == {
        "started": 1,
        "completed": 0,
        "failed": 0,
        "reconciliation_required": 0,
    }
    assert info["nodes"][1]["events_last_5m"]["failed"] == 1
    assert len(info["events"]) == 1 and info["events"][0]["node_id"] == "alpha"
    assert "private" not in str(info)
    assert (await executor.call_async("demo.cluster.status", {}, context=caller("ops", True)))[
        "events"
    ] == []
