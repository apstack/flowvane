"""Tests for WebhookGateway._execute_task (flowvane.scheduler.gateway.webhook)."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from flowvane.core.types import TaskTreeNode
from flowvane.core.storage.sqlalchemy.models import TaskModel
from flowvane.scheduler.gateway.webhook import WebhookConfig, WebhookGateway
from flowvane.scheduler.internal import scheduled_dispatch_key


@asynccontextmanager
async def _fake_session():
    yield MagicMock()


@pytest.mark.asyncio
async def test_execute_task_surfaces_schedule_advance_failure(caplog) -> None:
    """Regression: complete_scheduled_run's return value was discarded
    entirely. When it returns None (an internal failure to advance the
    schedule, e.g. a corrupt stored schedule), the task's own execution
    result silently masked it — the task could remain "due" for an external
    poller to re-trigger despite having already run once, undermining
    effectively-once dispatch. (Review CRITICAL #12)
    """
    definition = SimpleNamespace(id="sched1")
    run_instance = SimpleNamespace(
        id="run1", status="completed", result={"ok": True}, error=None, has_children=False
    )
    run_tree = TaskTreeNode(TaskModel(id="run1", name="report"))

    repo = AsyncMock()
    repo.get_task_by_id.side_effect = [run_instance, run_instance]
    repo.lock_schedule.return_value = definition
    repo.scheduled_occurrence_exists.return_value = False
    repo.get_task_tree_for_api.return_value = run_tree
    repo.complete_scheduled_run.return_value = None  # schedule failed to advance

    creator = MagicMock()
    creator.task_repository = repo
    creator.instantiate_scheduled_run = AsyncMock(return_value=run_tree)

    executor = MagicMock()
    executor.execute_task_tree = AsyncMock(return_value=None)

    with (
        patch("flowvane.core.storage.create_pooled_session", side_effect=_fake_session),
        patch(
            "flowvane.core.storage.sqlalchemy.task_repository.TaskRepository",
            return_value=repo,
        ),
        patch("flowvane.core.execution.task_creator.TaskCreator", return_value=creator),
        patch("flowvane.core.execution.task_executor.TaskExecutor", return_value=executor),
    ):
        gateway = WebhookGateway()
        with caplog.at_level(logging.ERROR):
            result = await gateway._execute_task("sched1")

    # A failed advancement now prevents execution and rolls back the clone.
    assert result["success"] is False
    assert "advance schedule" in result["error"]
    executor.execute_task_tree.assert_not_awaited()
    repo.db.rollback.assert_awaited_once()
    assert any("schedule" in record.message.lower() for record in caplog.records)


@pytest.mark.asyncio
async def test_execute_task_reports_schedule_advanced_on_success() -> None:
    definition = SimpleNamespace(id="sched1")
    run_instance = SimpleNamespace(
        id="run1", status="completed", result={"ok": True}, error=None, has_children=False
    )
    run_tree = TaskTreeNode(TaskModel(id="run1", name="report"))

    repo = AsyncMock()
    repo.get_task_by_id.side_effect = [run_instance, run_instance]
    repo.lock_schedule.return_value = definition
    repo.scheduled_occurrence_exists.return_value = False
    repo.get_task_tree_for_api.return_value = run_tree
    repo.complete_scheduled_run.return_value = definition  # advanced successfully

    creator = MagicMock()
    creator.task_repository = repo
    creator.instantiate_scheduled_run = AsyncMock(return_value=run_tree)

    executor = MagicMock()
    executor.execute_task_tree = AsyncMock(return_value=None)

    with (
        patch("flowvane.core.storage.create_pooled_session", side_effect=_fake_session),
        patch(
            "flowvane.core.storage.sqlalchemy.task_repository.TaskRepository",
            return_value=repo,
        ),
        patch("flowvane.core.execution.task_creator.TaskCreator", return_value=creator),
        patch("flowvane.core.execution.task_executor.TaskExecutor", return_value=executor),
    ):
        gateway = WebhookGateway(WebhookConfig(timeout=75))
        result = await gateway._execute_task("sched1")

    assert run_tree.task.params["task_timeout"] == 75
    assert result["success"] is True
    assert result["schedule_advanced"] is True


@pytest.mark.asyncio
async def test_execute_task_stamps_same_idempotency_key_as_poll_dispatch() -> None:
    """Regression: the webhook (push-dispatch) path never stamped an
    idempotency_key when instantiating a scheduled run, unlike the
    poll/leader dispatch path (scheduler/internal.py). A webhook trigger
    racing the poll loop for the same due slot could therefore both
    succeed, executing the same occurrence twice — breaking
    effectively-once dispatch. (Review CRITICAL #69)
    """
    definition = SimpleNamespace(
        id="sched1", next_run_at=datetime(2026, 7, 8, 9, 0, tzinfo=timezone.utc)
    )
    run_instance = SimpleNamespace(
        id="run1", status="completed", result={"ok": True}, error=None, has_children=False
    )
    run_tree = TaskTreeNode(TaskModel(id="run1", name="report"))

    repo = AsyncMock()
    repo.get_task_by_id.side_effect = [run_instance, run_instance]
    repo.lock_schedule.return_value = definition
    repo.scheduled_occurrence_exists.return_value = False
    repo.get_task_tree_for_api.return_value = run_tree
    repo.complete_scheduled_run.return_value = definition

    creator = MagicMock()
    creator.task_repository = repo
    creator.instantiate_scheduled_run = AsyncMock(return_value=run_tree)

    executor = MagicMock()
    executor.execute_task_tree = AsyncMock(return_value=None)

    with (
        patch("flowvane.core.storage.create_pooled_session", side_effect=_fake_session),
        patch(
            "flowvane.core.storage.sqlalchemy.task_repository.TaskRepository",
            return_value=repo,
        ),
        patch("flowvane.core.execution.task_creator.TaskCreator", return_value=creator),
        patch("flowvane.core.execution.task_executor.TaskExecutor", return_value=executor),
    ):
        gateway = WebhookGateway()
        await gateway._execute_task("sched1")

    expected_key = scheduled_dispatch_key(definition)
    assert expected_key is not None
    creator.instantiate_scheduled_run.assert_awaited_once_with(
        definition, _save=False, idempotency_key=expected_key
    )
