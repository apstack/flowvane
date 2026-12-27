"""Exercise coordination with independent database sessions on real PostgreSQL."""

from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from flowvane.core.distributed.config import DistributedConfig
from flowvane.core.distributed.leader_election import LeaderElection
from flowvane.core.distributed.lease_manager import LeaseManager
from flowvane.core.distributed.node_registry import NodeRegistry
from flowvane.core.storage.sqlalchemy.models import DistributedNode, TaskModel, TaskEvent, TaskLease
from tests.integration.postgres_helpers import postgres_session

pytestmark = pytest.mark.integration


def _cluster(session: Session) -> tuple[LeaderElection, LeaseManager]:
    factory = sessionmaker(session.get_bind(), expire_on_commit=False)
    config = DistributedConfig()
    registry = NodeRegistry(factory, config)
    for node in ("one", "two"):
        registry.register_node(node, ["default"])
    return LeaderElection(factory, config), LeaseManager(factory, config)


def test_fast_client_cannot_replace_live_leader(postgres_database_url: str) -> None:
    with postgres_session(postgres_database_url) as session:
        election, _ = _cluster(session)
        assert election.try_acquire("one")[0]
        ahead = datetime.now(timezone.utc) + timedelta(minutes=5)
        with patch("flowvane.core.distributed.leader_election._utcnow", return_value=ahead):
            assert not election.try_acquire("two")[0]
            assert election.get_current_leader() == "one"


def test_fast_client_cannot_recover_live_work(postgres_database_url: str) -> None:
    with postgres_session(postgres_database_url) as session:
        _, leases = _cluster(session)
        session.add(TaskModel(id="live", name="test"))
        session.commit()
        owner = leases.acquire_lease("live", "one")
        assert owner
        ahead = datetime.now(timezone.utc) + timedelta(minutes=5)
        with patch("flowvane.core.distributed.lease_manager._utcnow", return_value=ahead):
            leases.cleanup_expired_leases()
            assert leases.acquire_lease("live", "two") is None
        assert session.scalar(select(TaskLease.node_id)) == "one"


def test_distributed_ids_match_task_ids(postgres_database_url: str) -> None:
    from flowvane.core.distributed.events import emit_task_event
    from flowvane.core.distributed.idempotency import IdempotencyManager

    with postgres_session(postgres_database_url) as session:
        _, leases = _cluster(session)
        identifier = "x" * 255
        session.add(TaskModel(id=identifier, name="boundary"))
        session.commit()
        assert leases.acquire_lease(identifier, "one")
        factory = sessionmaker(session.get_bind())
        emit_task_event(factory, identifier, "task_started", "one")
        assert session.scalar(select(TaskEvent.task_id)) == identifier
        cache = IdempotencyManager(factory)
        cache.store_result(identifier, 1, "key", {"value": 1})
        assert cache.check_cached_result("key")[0]


def test_migrate_worker_id_width_preserves_existing_leases(postgres_database_url: str) -> None:
    from importlib import import_module
    from sqlalchemy import Engine, inspect, text

    migration = import_module(
        "flowvane.core.storage.migrations.009_widen_worker_task_ids"
    ).WidenWorkerTaskIds()
    with postgres_session(postgres_database_url) as session:
        engine = session.get_bind()
        assert isinstance(engine, Engine)
        _, leases = _cluster(session)
        session.add(TaskModel(id="old", name="test"))
        session.commit()
        lease = leases.acquire_lease("old", "one")
        assert lease
        tables = ("apflow_task_leases", "apflow_task_events", "apflow_execution_idempotency")
        with engine.begin() as connection:
            for table in tables:
                connection.execute(
                    text(f"ALTER TABLE {table} ALTER COLUMN task_id TYPE VARCHAR(100)")
                )
        migration.upgrade(engine)
        migration.upgrade(engine)
        for table in tables:
            columns = inspect(engine).get_columns(table)
            assert (
                next(getattr(c["type"], "length") for c in columns if c["name"] == "task_id") == 255
            )
        assert leases.renew_lease(lease.lease_token)


@pytest.mark.asyncio
async def test_fast_scheduler_cannot_consume_a_future_slot(postgres_database_url: str) -> None:
    from flowvane.core.storage.session import session_factory_for
    from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository
    from flowvane.scheduler.internal import InternalScheduler

    with postgres_session(postgres_database_url) as session:
        repo = TaskRepository(session)
        now = datetime.now(timezone.utc)
        future = now + timedelta(minutes=2)
        session.add(
            TaskModel(
                id="future",
                name="test",
                schedule_enabled=True,
                schedule_type="interval",
                schedule_expression="60",
                next_run_at=future,
            )
        )
        session.commit()
        scheduler = InternalScheduler(
            dispatch_only=True, session_factory=session_factory_for(session)
        )
        with (
            patch("flowvane.scheduler.internal.datetime") as scheduler_clock,
            patch("flowvane.core.storage.sqlalchemy.task_repository.datetime") as storage_clock,
        ):
            scheduler_clock.now.return_value = storage_clock.now.return_value = now + timedelta(
                minutes=5
            )
            assert await scheduler._get_due_tasks() == []
            assert await repo.lock_schedule("future", future) is None
            # Explicit caller-provided cutoffs still support previewing future slots.
            assert len(await repo.get_due_scheduled_tasks(before=future)) == 1
            advanced = await repo.complete_scheduled_run("future")
            assert advanced and advanced.last_run_at and advanced.last_run_at < future
            assert advanced.next_run_at and advanced.next_run_at < future


def test_finalization_rechecks_expiry_after_waiting_for_root(postgres_database_url: str) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from unittest.mock import AsyncMock

    from sqlalchemy import func, update
    from flowvane.core.distributed.idempotency import IdempotencyManager
    from flowvane.core.distributed.worker import WorkerRuntime

    with postgres_session(postgres_database_url) as session:
        factory = sessionmaker(session.get_bind(), expire_on_commit=False)
        config = DistributedConfig()
        _, leases = _cluster(session)
        worker = WorkerRuntime(
            "one",
            config,
            factory,
            NodeRegistry(factory, config),
            leases,
            IdempotencyManager(factory),
            AsyncMock(),
        )
        session.add(TaskModel(id="locked", name="locked", status="in_progress"))
        session.commit()
        lease = leases.acquire_lease("locked", "one")
        assert lease
        session.execute(
            update(TaskLease)
            .where(TaskLease.task_id == "locked")
            .values(expires_at=func.clock_timestamp() + timedelta(seconds=1))
        )
        session.commit()
        with ThreadPoolExecutor(max_workers=1) as pool:
            with session.begin():
                session.get(TaskModel, "locked", with_for_update=True)
                result = pool.submit(
                    worker._finalize_task, "locked", lease.lease_token, "completed"
                )
                session.execute(select(func.pg_sleep(1.2)))
            assert not result.result(timeout=5)
        assert session.scalar(select(TaskModel.status)) == "in_progress"
        assert session.scalar(select(TaskLease.node_id)) == "one"


def test_registry_returns_readable_health_after_commit(postgres_database_url: str) -> None:
    from sqlalchemy import update

    with postgres_session(postgres_database_url) as session:
        factory = sessionmaker(session.get_bind())
        config = DistributedConfig()
        registry = NodeRegistry(factory, config)
        node = registry.register_node("probe", ["default"], {"region": "test"})
        assert node.node_id == "probe"
        assert not registry.get_healthy_nodes(capabilities={"region": "other"})
        assert registry.get_healthy_nodes(capabilities={"region": "test"})[0].node_id == "probe"
        for threshold, detect, status in (
            (config.node_stale_threshold_seconds, registry.detect_stale_nodes, "stale"),
            (config.node_dead_threshold_seconds, registry.detect_dead_nodes, "dead"),
        ):
            heartbeat = datetime.now(timezone.utc) - timedelta(seconds=threshold + 1)
            session.execute(
                update(DistributedNode)
                .where(DistributedNode.node_id == node.node_id)
                .values(heartbeat_at=heartbeat)
            )
            session.commit()
            assert detect()[0].status == status
            assert detect() == []
        registry.heartbeat("probe")
        assert registry.get_healthy_nodes()[0].status == "healthy"


@pytest.mark.asyncio
async def test_external_executor_does_not_hold_postgres_transaction(
    postgres_database_url: str,
) -> None:
    from typing import Any
    from flowvane.core.execution.task_executor import TaskExecutor
    from flowvane.core.extensions import get_registry
    from flowvane.core.base import BaseTask

    held: list[bool] = []
    with postgres_session(postgres_database_url) as session:

        class TransactionProbe(BaseTask):
            id = "postgres_transaction_probe"
            name = "Inspect transaction"
            description = "Check the session during a remote operation."
            result_format = "envelope"

            async def execute(self, inputs: dict[str, Any]) -> dict[str, Any]:
                held.append(session.in_transaction())
                return {"result": "ok"}

        registry = get_registry()
        registry.register(TransactionProbe(), executor_class=TransactionProbe)
        try:
            task = TaskModel(id="probe", name="probe", params={"executor_id": TransactionProbe.id})
            session.add(task)
            session.commit()
            result = await TaskExecutor().execute_task_by_id("probe", db_session=session)
            assert result["status"] == "completed"
            assert held == [False]
        finally:
            registry.unregister(TransactionProbe.id)
