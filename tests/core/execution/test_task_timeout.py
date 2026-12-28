"""Executor deadlines preserve the physical attempt and its uncertain outcome."""

import asyncio
from threading import Event
from typing import Any
from unittest.mock import AsyncMock

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session

from flowvane.adapters.function_executor import function_executor
from flowvane.core.base import BaseTask
from flowvane.core.execution.task_executor import TaskExecutor
from flowvane.core.execution.task_manager import TaskManager
from flowvane.core.extensions.decorators import executor_register
from flowvane.core.storage.sqlalchemy.models import ExecutionAttempt, WorkflowRun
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
