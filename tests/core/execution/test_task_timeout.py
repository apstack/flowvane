"""Executor deadlines preserve the physical attempt and its uncertain outcome."""

import asyncio
from threading import Event
from typing import Any
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from flowvane.adapters.function_executor import function_executor
from flowvane.core.base import BaseTask
from flowvane.core.execution.task_executor import TaskExecutor
from flowvane.core.execution.task_manager import TaskManager
from flowvane.core.extensions.decorators import executor_register
from flowvane.core.storage.sqlalchemy.models import Base, ExecutionAttempt, WorkflowRun
from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository
from flowvane.scheduler.base import SchedulerConfig


@pytest.mark.asyncio
@pytest.mark.parametrize("sync", [False, True])
async def test_timeout_fails_task_without_replaying_unknown_work(
    sync_db_session: Session, sync: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    release = Event()
    cancel = AsyncMock(return_value={"status": "failed"})
    monkeypatch.setattr(BaseTask, "cancel", cancel)

    @function_executor(id="deadline_sync", description="Blocking function", override=True)
    def blocking(inputs: dict[str, Any]) -> None:
        release.wait(2)

    @executor_register(override=True)
    class WaitingTask(BaseTask):
        id = "deadline_async"
        name = "Async deadline"
        description = "Wait for a cancellation"

        async def execute(self, inputs: dict[str, Any]) -> None:
            await asyncio.sleep(2)

    repo = TaskRepository(sync_db_session)
    task = await repo.create_task(
        name="timeout",
        params={"executor_id": "deadline_sync" if sync else "deadline_async", "task_timeout": 0.05},
        max_attempts=2,
    )
    try:
        await TaskExecutor().execute_task_by_id(task.id, db_session=sync_db_session)
    finally:
        release.set()
    sync_db_session.refresh(task)
    assert task.status == "failed"
    assert task.error_info and task.error_info["code"] == "TASK_TIMEOUT"
    assert not task.error_info["retryable"]
    cancel.assert_awaited_once()
    attempt = sync_db_session.scalars(
        select(ExecutionAttempt).where(ExecutionAttempt.task_id == task.id)
    ).one()
    assert attempt.status == "unknown"
    assert attempt.error_info and attempt.error_info["code"] == "TASK_TIMEOUT"
    run = sync_db_session.get(WorkflowRun, task.id)
    assert run and run.status == "reconciliation_required"


@pytest.mark.parametrize("value", [0, -1, True, float("nan"), float("inf"), "1"])
def test_scheduler_rejects_invalid_deadlines(value: Any) -> None:
    with pytest.raises(ValueError, match="task_timeout"):
        SchedulerConfig(task_timeout=value)


@pytest.mark.asyncio
async def test_executor_timeout_is_not_reclassified(sync_db_session: Session) -> None:
    manager = TaskManager(sync_db_session)
    executor = AsyncMock()
    executor.execute.side_effect = TimeoutError("provider timeout")
    event = asyncio.Event()
    with pytest.raises(TimeoutError, match="provider timeout"):
        await manager._invoke_executor(executor, {}, "provider", event, 1)
    assert not event.is_set()


@pytest.mark.asyncio
async def test_task_timeout_rejects_late_result_after_cancellation(
    sync_db_session: Session,
) -> None:
    from flowvane.core.execution.errors import ExecutorError

    async def late_result(inputs: dict[str, Any]) -> dict[str, bool]:
        try:
            await asyncio.sleep(1)
        except asyncio.CancelledError:
            return {"late": True}
        return {}

    executor = AsyncMock()
    executor.execute.side_effect = late_result
    event = asyncio.Event()
    manager = TaskManager(sync_db_session)
    with pytest.raises(ExecutorError, match="exceeded"):
        await manager._invoke_executor(executor, {}, "late", event, 0.01)
    assert event.is_set()


def _register_cleanup_task(
    session: Session | AsyncSession, cleanup: str
) -> tuple[asyncio.Event, asyncio.Event]:
    stopped = asyncio.Event()
    notified = asyncio.Event()
    interrupted = asyncio.Event()

    async def wait_for_interrupt() -> None:
        try:
            await asyncio.Event().wait()
        finally:
            interrupted.set()

    @executor_register(override=True)
    class CleanupTask(BaseTask):
        id = "deadline_cleanup"
        name = "Cleanup"
        description = "Test cancellation cleanup"

        def token_reservation_bound(self, inputs: dict[str, Any]) -> int:
            return 10

        async def execute(self, inputs: dict[str, Any]) -> None:
            if cleanup == "stale":
                from flowvane.core.execution.context import current_invocation_id
                from flowvane.governance.usage import UsageRecorder

                invocation = current_invocation_id.get()
                assert invocation is not None
                await UsageRecorder(session).record(invocation, "early", {"total": 3})
            try:
                await asyncio.sleep(10)
            finally:
                if cleanup == "wait":
                    await stopped.wait()
                if cleanup == "raise":
                    raise ValueError("cleanup failed")
                if cleanup == "stuck":
                    await wait_for_interrupt()

        async def cancel(self) -> Any:
            if self.cancellation_checker and self.cancellation_checker():
                notified.set()
            stopped.set()
            if cleanup == "invalid":
                return "invalid"
            if cleanup == "notify_stuck":
                await wait_for_interrupt()
            if cleanup in {"partial", "stale"}:
                return {"status": "failed", "token_usage": {"total": 2}}
            return {"status": "failed"}

    return notified, interrupted


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "cleanup", ["wait", "raise", "partial", "stuck", "stale", "invalid", "notify_stuck"]
)
async def test_expired_deadline_survives_executor_cleanup(
    sync_db_session: Session, cleanup: str
) -> None:
    from flowvane.governance.ledger import BudgetLedger

    notified, interrupted = _register_cleanup_task(sync_db_session, cleanup)
    ledger = BudgetLedger(sync_db_session)
    await ledger.configure_scope("timeout", 10)
    repo = TaskRepository(sync_db_session)
    task = await repo.create_task(
        name="cleanup",
        budget_scope_id="timeout",
        params={"executor_id": "deadline_cleanup", "task_timeout": 0.02},
    )
    async with asyncio.timeout(3):
        await TaskExecutor().execute_task_by_id(task.id, db_session=sync_db_session)
        if cleanup in {"stuck", "notify_stuck"}:
            await interrupted.wait()
    sync_db_session.refresh(task)
    assert task.error_info and task.error_info["code"] == "TASK_TIMEOUT"
    assert notified.is_set()
    attempt = sync_db_session.scalars(
        select(ExecutionAttempt).where(ExecutionAttempt.task_id == task.id)
    ).one()
    assert attempt.status == "unknown"
    run = sync_db_session.get(WorkflowRun, task.id)
    assert run and run.status == "reconciliation_required"
    snapshot = await ledger.get_scope("timeout")
    assert snapshot.unknown_tokens == 10
    if cleanup in {"partial", "stale"}:
        assert task.token_usage["total"] == (3 if cleanup == "stale" else 2)


@pytest.mark.asyncio
async def test_stale_cancellation_snapshot_preserves_async_timeout() -> None:
    engine = create_async_engine("sqlite+aiosqlite://")
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        async with AsyncSession(engine, expire_on_commit=False) as session:
            _register_cleanup_task(session, "stale")
            task = await TaskRepository(session).create_task(
                name="async cleanup",
                params={"executor_id": "deadline_cleanup", "task_timeout": 0.1},
            )
            await TaskExecutor().execute_task_by_id(task.id, db_session=session)
            await session.refresh(task)
            assert task.error_info and task.error_info["code"] == "TASK_TIMEOUT"
            assert task.token_usage["total"] == 3
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_external_cancellation_notifies_and_drains_timed_invocation(
    sync_db_session: Session,
) -> None:
    started, stopped, exited = asyncio.Event(), asyncio.Event(), asyncio.Event()
    signal = asyncio.Event()

    async def execute(inputs: dict[str, Any]) -> None:
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            await stopped.wait()
            exited.set()

    async def cancel() -> dict[str, str]:
        stopped.set()
        return {"status": "cancelled"}

    executor = AsyncMock()
    executor.execute.side_effect = execute
    executor.cancel.side_effect = cancel
    manager = TaskManager(sync_db_session, executor_instances={"shutdown": executor})
    parent = asyncio.create_task(manager._invoke_executor(executor, {}, "shutdown", signal, 10))
    try:
        await asyncio.wait_for(started.wait(), 2)
        parent.cancel()
        with pytest.raises(asyncio.CancelledError):
            await parent
        assert signal.is_set() and exited.is_set()
        executor.cancel.assert_awaited_once()
    finally:
        stopped.set()
        await asyncio.sleep(0)
