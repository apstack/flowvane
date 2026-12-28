"""Scheduled occurrences are admitted once, including across leader handoffs."""

import asyncio
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.orm import Session

from flowvane.core.execution.task_creator import TaskCreator
from flowvane.core.execution.errors import ValidationError
from flowvane.core.storage.session import session_factory_for
from flowvane.core.storage.sqlalchemy.models import Base, TaskModel
from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository
from flowvane.scheduler.gateway.webhook import WebhookGateway
from flowvane.scheduler.internal import (
    InternalScheduler,
    dispatch_scheduled_run,
    scheduled_dispatch_key,
)


async def _due_definition(repo: TaskRepository[TaskModel], kind: str = "once") -> TaskModel:
    due = datetime.now(timezone.utc) - timedelta(minutes=1)
    return await repo.create_task(
        name="report",
        schemas={"method": "aggregate_results_executor"},
        schedule_type=kind,
        schedule_expression=due.isoformat() if kind == "once" else "3600",
        schedule_enabled=True,
        requires_submission=True,
        next_run_at=due,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["once", "interval"])
@pytest.mark.parametrize("dispatch_only", [True, False])
async def test_poll_does_not_consume_another_slot_after_handoff(
    use_test_db_session: Session, kind: str, dispatch_only: bool
) -> None:
    repo = TaskRepository(use_test_db_session)
    definition = await _due_definition(repo, kind)
    factory = session_factory_for(use_test_db_session)
    first, second = [
        InternalScheduler(dispatch_only=dispatch_only, session_factory=factory) for _ in range(2)
    ]
    (a,), (b,) = await first._get_due_tasks(), await second._get_due_tasks()
    await first._execute_task(a["id"], a["next_run_at"])
    await second._execute_task(b["id"], b["next_run_at"])
    runs = await repo.list_scheduled_runs(definition.id)
    assert len(runs) == 1
    assert runs[0].idempotency_key is not None
    assert runs[0].requires_submission is False
    assert runs[0].status == ("pending" if dispatch_only else "completed")
    stored = await repo.get_task_by_id(definition.id)
    assert stored and stored.run_count == 1
    assert stored.schedule_enabled == (kind == "interval")


@pytest.mark.asyncio
@pytest.mark.parametrize("webhook", [True, False])
@pytest.mark.parametrize("failure", ["clone", "advance"])
async def test_dispatch_rolls_back_once_on_creation_or_advancement_failure(
    use_test_db_session: Session, webhook: bool, failure: str
) -> None:
    repo = TaskRepository(use_test_db_session)
    definition = await _due_definition(repo)
    original_slot = definition.next_run_at
    method = (
        (TaskCreator, "instantiate_scheduled_run")
        if failure == "clone"
        else (TaskRepository, "complete_scheduled_run")
    )
    with patch.object(*method, side_effect=RuntimeError("write failure")):
        if webhook:
            result = await WebhookGateway()._execute_task(definition.id)
            assert result["success"] is False
        else:
            await InternalScheduler()._execute_task_via_db(definition.id)
    stored = await repo.get_task_by_id(definition.id)
    assert stored and stored.run_count == 0 and stored.schedule_enabled
    assert stored.last_run_at is None and stored.next_run_at == original_slot
    assert await repo.list_scheduled_runs(definition.id) == []
    await InternalScheduler(dispatch_only=True)._execute_task_via_db(definition.id, original_slot)
    assert len(await repo.list_scheduled_runs(definition.id)) == 1


@pytest.mark.asyncio
async def test_poll_rechecks_leadership_and_schedule_eligibility(
    use_test_db_session: Session,
) -> None:
    repo = TaskRepository(use_test_db_session)
    definition = await _due_definition(repo)
    allowed = True
    scheduler = InternalScheduler(dispatch_only=True, can_dispatch=lambda: allowed)
    (row,) = await scheduler._get_due_tasks()
    allowed = False
    await scheduler._execute_task(row["id"], row["next_run_at"])
    assert await repo.list_scheduled_runs(definition.id) == []
    allowed = True
    await repo.update_task(definition.id, schedule_enabled=False)
    await scheduler._execute_task(row["id"], row["next_run_at"])
    assert await repo.list_scheduled_runs(definition.id) == []


@pytest.mark.asyncio
async def test_leader_expiry_before_commit_rolls_back_staged_clone(
    use_test_db_session: Session,
) -> None:
    repo = TaskRepository(use_test_db_session)
    definition = await _due_definition(repo)
    check = Mock(side_effect=[True, False])
    scheduler = InternalScheduler(dispatch_only=True, can_dispatch=check)
    await scheduler._execute_task(definition.id, definition.next_run_at)
    assert check.call_count == 2
    assert await repo.list_scheduled_runs(definition.id) == []
    assert definition.schedule_enabled and definition.run_count == 0


@pytest.mark.asyncio
async def test_webhook_does_not_consume_slot_advanced_by_poll(use_test_db_session: Session) -> None:
    repo = TaskRepository(use_test_db_session)
    definition = await _due_definition(repo, "interval")
    key = scheduled_dispatch_key(definition)
    await InternalScheduler(dispatch_only=True)._execute_task(definition.id, definition.next_run_at)
    result = await WebhookGateway()._execute_task(definition.id, key)
    assert result["success"] is False
    assert len(await repo.list_scheduled_runs(definition.id)) == 1
    assert definition.run_count == 1


@pytest.mark.asyncio
async def test_concurrent_dispatch_commits_one_clone_per_slot(tmp_path: Path) -> None:
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'dispatch.db'}")
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        async with factory() as session:
            definition = await _due_definition(TaskRepository(session))

        async def fire() -> str | None:
            async with factory() as session:
                return await dispatch_scheduled_run(session, definition.id, definition.next_run_at)

        claims = await asyncio.gather(fire(), fire())
        assert claims.count(None) == 1
        async with factory() as session:
            repo = TaskRepository(session)
            (run,) = await repo.list_scheduled_runs(definition.id)
            assert run.id in claims
            stored = await repo.get_task_by_id(definition.id)
            assert stored and stored.run_count == 1 and not stored.schedule_enabled
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_replaced_leader_cannot_commit_with_stale_local_lease(
    use_test_db_session: Session,
) -> None:
    from flowvane.core.storage.sqlalchemy.models import ClusterLeader, DistributedNode

    repo = TaskRepository(use_test_db_session)
    definition = await _due_definition(repo)
    now = datetime.now(timezone.utc)
    use_test_db_session.add(
        DistributedNode(node_id="next", executor_types=[], status="healthy", heartbeat_at=now)
    )
    use_test_db_session.commit()
    use_test_db_session.add(
        ClusterLeader(node_id="next", lease_token="new", expires_at=now + timedelta(seconds=30))
    )
    use_test_db_session.commit()
    identifier, slot = definition.id, definition.next_run_at
    assert (
        await dispatch_scheduled_run(
            use_test_db_session,
            identifier,
            slot,
            leader_token="previous",
            can_dispatch=lambda: True,
        )
        is None
    )
    assert not await repo.list_scheduled_runs(identifier)
    assert await dispatch_scheduled_run(use_test_db_session, identifier, slot, leader_token="new")


@pytest.mark.asyncio
async def test_dispatch_freezes_timeout_without_changing_definition(
    use_test_db_session: Session,
) -> None:
    from flowvane.scheduler.base import SchedulerConfig

    repo = TaskRepository(use_test_db_session)
    definition = await _due_definition(repo)
    await repo.create_task(
        name="child",
        parent_id=definition.id,
        params={"task_timeout": 2, "executor_id": "aggregate_results_executor"},
    )
    scheduler = InternalScheduler(
        config=SchedulerConfig(task_timeout=17),
        session_factory=session_factory_for(use_test_db_session),
        dispatch_only=True,
    )
    await scheduler._execute_task_via_db(definition.id, definition.next_run_at)
    (run,) = await repo.list_scheduled_runs(definition.id)
    assert run.params["task_timeout"] == 17
    (child,) = await repo.get_child_tasks_by_parent_id(run.id)
    assert child.params == {"task_timeout": 2, "executor_id": "aggregate_results_executor"}
    use_test_db_session.refresh(definition)
    assert "task_timeout" not in (definition.params or {})


@pytest.mark.asyncio
async def test_scheduler_deadline_reaches_invocation_and_task_get(
    use_test_db_session: Session,
) -> None:
    from flowvane.adapters.function_executor import function_executor
    from flowvane.bridge.task_modules import TaskGetModule
    from flowvane.scheduler.base import SchedulerConfig

    @function_executor(id="scheduled_wait", description="Wait for timeout", override=True)
    async def wait_for_timeout(inputs: dict[str, object]) -> None:
        await asyncio.sleep(2)

    repo = TaskRepository(use_test_db_session)
    definition = await _due_definition(repo)
    definition.params = {"executor_id": "scheduled_wait"}
    use_test_db_session.commit()
    scheduler = InternalScheduler(
        config=SchedulerConfig(task_timeout=0.05),
        session_factory=session_factory_for(use_test_db_session),
    )
    await scheduler._execute_task_via_db(definition.id, definition.next_run_at)
    (run,) = await repo.list_scheduled_runs(definition.id)
    payload = await TaskGetModule(repo).execute({"task_id": run.id})
    assert payload["status"] == "failed"
    assert payload["params"]["task_timeout"] == 0.05
    assert payload["error_info"]["code"] == "TASK_TIMEOUT"


@pytest.mark.asyncio
async def test_invalid_timeout_rejected_before_create_or_update(
    use_test_db_session: Session,
) -> None:
    repo = TaskRepository(use_test_db_session)
    with pytest.raises(ValidationError, match="params"):
        await repo.create_task(name="bad", params=[["task_timeout", 0]])
    with pytest.raises(ValidationError, match="task_timeout"):
        await repo.create_task(name="bad", params={"task_timeout": 0})
    definition = await _due_definition(repo)
    with pytest.raises(ValidationError, match="task_timeout"):
        await repo.update_task(definition.id, params={"task_timeout": False})


@pytest.mark.asyncio
async def test_invalid_legacy_deadlines_cannot_starve_next_schedule(
    use_test_db_session: Session,
) -> None:
    from sqlalchemy import update
    from flowvane.scheduler.base import SchedulerConfig

    repo = TaskRepository(use_test_db_session)
    jobs = [await _due_definition(repo) for _ in range(3)]
    ids = [task.id for task in jobs]
    # Simulate rows created before timeout validation.
    use_test_db_session.execute(
        update(TaskModel).where(TaskModel.id == ids[0]).values(params={"task_timeout": 0})
    )
    use_test_db_session.execute(
        update(TaskModel).where(TaskModel.id == ids[1]).values(params=[["task_timeout", 0]])
    )
    use_test_db_session.commit()
    assert (
        await dispatch_scheduled_run(
            use_test_db_session, ids[0], jobs[0].next_run_at, can_dispatch=lambda: False
        )
        is None
    )
    unchanged = await repo.get_task_by_id(ids[0])
    assert unchanged and unchanged.schedule_enabled
    use_test_db_session.commit()
    scheduler = InternalScheduler(
        config=SchedulerConfig(max_concurrent_tasks=1),
        session_factory=session_factory_for(use_test_db_session),
        dispatch_only=True,
    )
    for _ in range(2):
        for due in await scheduler._get_due_tasks():
            await scheduler._execute_task_via_db(due["id"], due["next_run_at"])
    assert len(await repo.list_scheduled_runs(ids[2])) == 1
    for identifier in ids[:2]:
        stored = await repo.get_task_by_id(identifier)
        assert stored and not stored.schedule_enabled and stored.run_count == 0
        assert stored.error and ("task_timeout" in stored.error or "params" in stored.error)
