"""Live checks across application, dispatcher and cluster process boundaries."""

import asyncio
from datetime import datetime, timezone, timedelta
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, AsyncEngine

from flowvane.app import create_app
from flowvane.core.distributed.config import DistributedConfig
from flowvane.core.distributed.runtime import DistributedRuntime
from flowvane.core.execution.dispatch import TaskDispatcher
from flowvane.core.storage.sqlalchemy.models import ExecutionAttempt, WorkflowRun
from flowvane.scheduler.internal import dispatch_scheduled_run

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def test_postgres_service_draft_parallel_dispatch(postgres_database_url: str) -> None:
    app = create_app(postgres_database_url)
    assert isinstance(app.session, AsyncSession) and isinstance(app.session.bind, AsyncEngine)
    create = app.registry.get("flowvane.task.create_tree")
    submit = app.registry.get("flowvane.task.submit")
    assert create and submit
    try:
        params = {"executor_id": "aggregate_results_executor"}
        tasks = [
            {"id": "root", "name": "root", "params": params, "dependencies": ["left", "right"]},
            *[
                {
                    "id": name,
                    "name": name,
                    "params": params,
                    "inputs": {"number": 1},
                    "parent_id": "root",
                    "max_attempts": 1,
                }
                for name in ("left", "right")
            ],
        ]
        await create.execute({"tasks": tasks, "idempotency_key": "dag"})
        async with app.session_factory() as session:
            assert (await session.get(WorkflowRun, "root")) is None
            root = await app.task_repository.get_task_by_id("root")
            assert root and root.requires_submission
        await submit.execute({"task_id": "root"})
        await TaskDispatcher(app.session_factory).run_once()
        async with app.session_factory() as session:
            run = await session.get(WorkflowRun, "root")
            assert run and run.status == "completed"
            attempts = (await session.scalars(select(ExecutionAttempt))).all()
            assert sorted(row.task_id for row in attempts) == ["left", "right", "root"]
            assert all(row.status == "completed" for row in attempts)
    finally:
        await app.session.close()
        await app.session.bind.dispose()


async def test_postgres_concurrent_dispatch_once(postgres_database_url: str) -> None:
    app = create_app(postgres_database_url)
    assert isinstance(app.session, AsyncSession) and isinstance(app.session.bind, AsyncEngine)
    due = datetime.now(timezone.utc) - timedelta(minutes=1)
    try:
        definition = await app.task_repository.create_task(
            name="once",
            schedule_type="once",
            schedule_enabled=True,
            next_run_at=due,
            schedule_expression=due.isoformat(),
            requires_submission=True,
        )

        async def dispatch() -> str | None:
            async with app.session_factory() as session:
                return await dispatch_scheduled_run(session, definition.id, due)

        results = await asyncio.gather(dispatch(), dispatch())
        assert sum(result is not None for result in results) == 1
        await app.session.refresh(definition)
        assert definition.run_count == 1 and not definition.schedule_enabled
        assert len(await app.task_repository.list_scheduled_runs(definition.id)) == 1
    finally:
        await app.session.close()
        await app.session.bind.dispose()


async def test_postgres_takeover_leaves_service_drafts_alone(postgres_database_url: str) -> None:
    app = create_app(postgres_database_url)
    assert isinstance(app.session, AsyncSession) and isinstance(app.session.bind, AsyncEngine)
    create = app.registry.get("flowvane.task.create")
    assert create
    observed: list[str] = []

    async def execute(task: Any) -> dict[str, Any]:
        observed.append(task.id)
        return {"status": "completed"}

    nodes = [
        DistributedRuntime.from_session(
            app.session,
            DistributedConfig(
                enabled=True,
                node_id=name,
                leader_renew_seconds=1,
                leader_lease_seconds=4,
                heartbeat_interval_seconds=1,
                poll_interval_seconds=1,
                scheduling_enabled=True,
            ),
            execute,
        )
        for name in ("first", "second")
    ]
    first, second = nodes
    running = []
    try:
        draft = await create.execute({"name": "draft"})
        for node in nodes:
            running.append(asyncio.create_task(node.start()))
            await asyncio.sleep(0)
        assert first.is_leader and second.current_role == "worker"
        assert second._lease_manager.acquire_lease(draft["id"], "second") is None
        await first.shutdown()
        await running[0]
        async with asyncio.timeout(8):
            while not second.is_leader:
                await asyncio.sleep(0.05)
            job = await app.task_repository.create_task(name="legacy")
            while not observed:
                await asyncio.sleep(0.05)
            assert observed == [job.id]
    finally:
        for node, future in zip(nodes, running):
            if not future.done():
                await node.shutdown()
            await future
            node._session_factory.kw["bind"].dispose()
        await app.session.close()
        await app.session.bind.dispose()
