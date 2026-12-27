"""A durable run keeps an immutable definition and cannot be executed twice."""

import pytest
from pathlib import Path
from datetime import datetime, timedelta, timezone
from apcore_kit.core.errors import ModuleError
from sqlalchemy import create_engine, update
from sqlalchemy.orm import Session, sessionmaker

from flowvane.core.storage.sqlalchemy.models import Base, TaskDispatch, TaskModel, WorkflowRun


@pytest.mark.asyncio
async def test_run_snapshots_definition_and_binds_every_node() -> None:
    from flowvane.core.execution.runs import RunService

    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine, expire_on_commit=False) as session:
        root = TaskModel.create({"id": "root", "name": "root"})
        child = TaskModel.create({"id": "child", "name": "child", "parent_id": "root"})
        session.add_all([root, child])
        session.commit()
        run = await RunService(session).ensure_run("root")
        original = run.definition_hash
        assert root.run_id == child.run_id == run.id
        assert len(run.definition_snapshot["tasks"]) == 2
        root.name = "changed"
        from flowvane.core.execution.errors import ValidationError

        with pytest.raises(ValidationError, match="immutable"):
            session.commit()
        session.rollback()
        assert (await RunService(session).ensure_run("root")).definition_hash == original
    engine.dispose()


@pytest.mark.asyncio
async def test_run_enrollment_preserves_archived_dependency_history() -> None:
    from flowvane.core.execution.runs import RunService

    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine, expire_on_commit=False) as session:
        root = TaskModel.create({"id": "root", "name": "root"})
        frozen = TaskModel.create(
            {
                "id": "frozen",
                "name": "frozen",
                "parent_id": "root",
                "origin_type": "archive",
                "status": "completed",
                "result": {"value": 1},
            }
        )
        session.add_all([root, frozen])
        session.commit()
        run = await RunService(session).ensure_run("root")
        assert frozen.run_id == run.id
        assert frozen.result == {"value": 1} and frozen.status == "completed"
    engine.dispose()


@pytest.mark.asyncio
async def test_expired_owner_cannot_finalize_run() -> None:
    from apcore_kit.core import Context
    from flowvane.core.execution.context import execution_context
    from flowvane.core.execution.runs import RunService

    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine, expire_on_commit=False) as session:
        session.add(TaskModel.create({"id": "root", "name": "root"}))
        session.commit()
        await RunService(session).start_run("root")
        session.add(
            TaskDispatch(
                task_id="root",
                state="running",
                owner_token="new-owner",
                lease_expires_at=datetime.now(timezone.utc) + timedelta(seconds=30),
            )
        )
        session.commit()
        marker = execution_context.set(
            Context.create(data={"dispatch_task_id": "root", "dispatch_token": "old-owner"})
        )
        try:
            await RunService(session).finish_run("root", "completed")
        finally:
            execution_context.reset(marker)
        session.expire_all()
        run = session.get(WorkflowRun, "root")
        assert run is not None and run.status == "running"
    engine.dispose()


@pytest.mark.asyncio
async def test_dispatch_recovery_preserves_unknown_budget_liability() -> None:
    from flowvane.core.execution.dispatch import TaskDispatcher
    from flowvane.core.storage.sqlalchemy.models import (
        BudgetAccount,
        BudgetReservation,
        ExecutionAttempt,
    )
    from sqlalchemy_session_proxy import SqlalchemySessionProxy

    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    factory = sessionmaker(engine, expire_on_commit=False)
    with factory() as session:
        session.add_all(
            [
                TaskModel.create({"id": "root", "name": "root", "status": "in_progress"}),
                TaskDispatch(
                    task_id="root",
                    state="running",
                    owner_token="expired",
                    lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=5),
                ),
                BudgetAccount(scope_id="scope", limit_tokens=10, reserved_tokens=5),
                BudgetReservation(
                    id="invocation",
                    scope_id="scope",
                    task_id="root",
                    state="reserved",
                    reserved_tokens=5,
                ),
                ExecutionAttempt(
                    id="invocation",
                    task_id="root",
                    run_id="root",
                    attempt_id=0,
                    attempt_number=1,
                    status="running",
                    started_at=datetime.now(timezone.utc),
                ),
            ]
        )
        session.commit()
        dispatcher = TaskDispatcher(factory)
        await dispatcher._recover(SqlalchemySessionProxy(session))
        await dispatcher._recover(SqlalchemySessionProxy(session))
        session.expire_all()
        account = session.get(BudgetAccount, "scope")
        reservation = session.get(BudgetReservation, "invocation")
        assert account is not None and reservation is not None
        assert account.reserved_tokens == 0 and account.unknown_tokens == 5
        assert reservation.state == "unknown" and reservation.actual_tokens is None
    engine.dispose()


@pytest.mark.asyncio
async def test_accepted_run_rejects_modified_executor_definition() -> None:
    from flowvane.core.execution.runs import RunService

    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine, expire_on_commit=False) as session:
        root = TaskModel.create({"id": "root", "name": "root", "schemas": {"method": "first"}})
        session.add(root)
        session.commit()
        await RunService(session).ensure_run("root")
        # Simulate an unsupported bulk writer bypassing normal ORM guards.
        session.execute(
            update(TaskModel).where(TaskModel.id == root.id).values(schemas={"method": "second"})
        )
        session.commit()
        with pytest.raises(ModuleError, match="definition changed"):
            await RunService(session).start_run("root")
    engine.dispose()


@pytest.mark.asyncio
@pytest.mark.parametrize("started", [False, True])
async def test_dispatch_requeues_only_when_no_invocation_started(started: bool) -> None:
    from flowvane.core.execution.dispatch import TaskDispatcher
    from flowvane.core.execution.runs import RunService
    from sqlalchemy_session_proxy import SqlalchemySessionProxy

    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    factory = sessionmaker(engine, expire_on_commit=False)
    with factory() as session:
        root = TaskModel.create({"id": "root", "name": "root"})
        session.add(root)
        if started:
            session.add(TaskModel.create({"id": "child", "name": "child", "parent_id": "root"}))
        session.commit()
        await RunService(session).start_run("root")
        if started:
            root.status = "completed"
            root.started_at = datetime.now(timezone.utc)
        session.add(
            TaskDispatch(
                task_id="root",
                state="running",
                owner_token="expired",
                lease_expires_at=datetime.now(timezone.utc) - timedelta(seconds=10),
            )
        )
        session.commit()
        await TaskDispatcher(factory)._recover(SqlalchemySessionProxy(session))
        session.expire_all()
        run = session.get(WorkflowRun, "root")
        dispatch = session.get(TaskDispatch, "root")
        assert run is not None and dispatch is not None
        expected = "reconciliation_required" if started else "accepted"
        assert run.status == expected
        assert dispatch.state == expected
    engine.dispose()


@pytest.mark.asyncio
async def test_terminal_run_rejects_another_start_without_resetting_tasks() -> None:
    from flowvane.core.execution.runs import RunService

    engine = create_engine("sqlite://")
    Base.metadata.create_all(engine)
    with Session(engine, expire_on_commit=False) as session:
        root = TaskModel.create({"id": "root", "name": "root", "status": "failed"})
        session.add(root)
        session.commit()
        service = RunService(session)
        run = await service.ensure_run("root")
        assert run.status == "failed"
        with pytest.raises(ModuleError, match="new run"):
            await service.start_run("root")
        assert root.status == "failed"
    engine.dispose()


@pytest.mark.asyncio
async def test_retry_dispatch_executes_children_below_frozen_completed_root(
    sync_db_session: Session,
) -> None:
    from apcore_kit.core import Context, Identity
    from flowvane.bridge.execution_modules import RunRetryModule
    from flowvane.core.base import BaseTask
    from flowvane.core.execution.dispatch import TaskDispatcher, accept_task
    from flowvane.core.execution.runs import RunService
    from flowvane.core.extensions import get_registry
    from flowvane.core.storage.session import session_factory_for
    from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository

    calls: list[str] = []

    class RetryProbe(BaseTask):
        id = "run_retry_lifecycle_probe"
        name = "Retry lifecycle probe"
        description = "Record actual child invocations below a frozen root"
        result_format = "envelope"

        async def execute(self, inputs: dict) -> dict:
            calls.append(inputs["step"])
            return {"result": inputs["step"]}

    registry = get_registry()
    registry.register(RetryProbe(), executor_class=RetryProbe, override=True)
    repository = TaskRepository(sync_db_session)
    try:
        root = await repository.create_task(
            name="root", user_id="alice", status="completed", result={"ok": True}
        )
        child = await repository.create_task(
            name="child",
            user_id="alice",
            parent_id=root.id,
            task_tree_id=root.id,
            status="failed",
            params={"executor_id": RetryProbe.id},
            inputs={"step": "child"},
        )
        await RunService(sync_db_session).ensure_run(root.id)
        context = Context.create(identity=Identity(id="alice"))
        receipt = await RunRetryModule(repository).execute(
            {"run_id": root.id, "idempotency_key": "new-run"}, context
        )
        await accept_task(sync_db_session, receipt["run_id"], context)
        await TaskDispatcher(session_factory_for(sync_db_session)).run_once()
        sync_db_session.expire_all()
        new_run = sync_db_session.get(WorkflowRun, receipt["run_id"])
        assert new_run is not None and new_run.status == "completed"
        assert calls == ["child"]
        historical_child = await repository.get_task_by_id(child.id)
        assert historical_child is not None and historical_child.status == "failed"
        await TaskDispatcher(session_factory_for(sync_db_session)).run_once()
        assert calls == ["child"]
    finally:
        registry.unregister(RetryProbe.id)


@pytest.mark.asyncio
@pytest.mark.parametrize("enrolled", [False, True])
async def test_pending_tree_with_prior_invocation_cannot_start(
    sync_db_session: Session, enrolled: bool
) -> None:
    from datetime import datetime, timezone
    from flowvane.core.execution.runs import RunService
    from flowvane.core.storage.sqlalchemy.models import ExecutionAttempt
    from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository

    repository = TaskRepository(sync_db_session)
    root = await repository.create_task(name="Legacy pending")
    service = RunService(sync_db_session)
    if enrolled:
        await service.ensure_run(root.id)
    sync_db_session.add(
        ExecutionAttempt(
            id="prior-physical-call",
            task_id=root.id,
            attempt_id=0,
            attempt_number=1,
            status="completed",
            started_at=datetime.now(timezone.utc),
            token_usage={"total": 7},
        )
    )
    sync_db_session.commit()
    with pytest.raises(ModuleError) as rejected:
        await service.start_run(root.id)
    assert rejected.value.code == "RUN_NOT_EXECUTABLE"
    sync_db_session.refresh(root)
    assert root.status == "pending"
    run = sync_db_session.get(WorkflowRun, root.id)
    assert run is not None and run.status == "reconciliation_required"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("required", "queued", "expected_run", "expected_output"),
    [
        (None, True, "failed", "completed"),
        (False, True, "completed", "completed"),
        (False, False, "completed", "completed"),
        (True, True, "failed", "blocked"),
    ],
)
async def test_run_deliverables_follow_dependency_edges(
    sync_db_session: Session,
    required: bool | None,
    queued: bool,
    expected_run: str,
    expected_output: str,
) -> None:
    from flowvane.bridge.execution_modules import RunGetModule, TaskSubmitModule
    from flowvane.bridge.task_modules import TaskExecuteModule
    from flowvane.core.base import BaseTask
    from flowvane.core.execution.dispatch import TaskDispatcher
    from flowvane.core.execution.task_creator import TaskCreator
    from flowvane.core.execution.task_manager import TaskManager
    from flowvane.core.extensions import get_registry
    from flowvane.core.storage.session import session_factory_for
    from flowvane.core.storage.sqlalchemy.models import ExecutionAttempt
    from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository

    calls: list[tuple[str, dict]] = []

    class DeliverableProbe(BaseTask):
        id = "run_deliverable_probe"
        name = "Run deliverable probe"
        description = "Record execution and fail a declared upstream step"
        result_format = "envelope"

        async def execute(self, inputs: dict) -> dict:
            calls.append((inputs["step"], inputs))
            if inputs["step"] == "source":
                raise ValueError("Source failed")
            return {"result": inputs["step"]}

    registry = get_registry()
    registry.register(DeliverableProbe(), executor_class=DeliverableProbe, override=True)
    try:
        dependency = {"id": "source", "required": bool(required)}
        if required is False:
            dependency["wait_for"] = "terminal"
        tree = await TaskCreator(sync_db_session).create_task_tree_from_array(
            [
                {
                    "id": "root",
                    "name": "root",
                    "params": {"executor_id": DeliverableProbe.id},
                    "inputs": {"step": "root"},
                },
                {
                    "id": "source",
                    "name": "source",
                    "parent_id": "root",
                    "priority": 2,
                    "params": {"executor_id": DeliverableProbe.id},
                    "inputs": {"step": "source"},
                    "max_attempts": 1,
                },
                {
                    "id": "output",
                    "name": "output",
                    "parent_id": "root",
                    "priority": 1,
                    "params": {"executor_id": DeliverableProbe.id},
                    "inputs": {"step": "output"},
                    "dependencies": [dependency],
                },
            ]
        )
        repository = TaskRepository(sync_db_session)
        submission = {"task_id": tree.task.id}
        if required is not None:
            submission["required_output_ids"] = ["output"]
        if queued:
            await TaskSubmitModule(repository).execute(submission)
            await TaskDispatcher(session_factory_for(sync_db_session)).run_once()
        else:
            result = await TaskExecuteModule(TaskManager(sync_db_session)).execute(submission)
            assert result["status"] == expected_run
        sync_db_session.expire_all()
        run = await RunGetModule(repository).execute({"run_id": tree.task.id})
        assert run["status"] == expected_run
        output = await repository.get_task_by_id("output")
        assert output is not None and output.status == expected_output
        source = await repository.get_task_by_id("source")
        assert source is not None and source.status == "failed"
        if required is not None:
            assert run["definition_snapshot"]["required_output_ids"] == ["output"]
            assert run["failed_task_ids"] == ["source"]
            assert calls[0][0] == "source"
        if expected_output == "blocked":
            assert output.error_info is not None
            assert output.error_info["upstream_task_ids"] == ["source"]
            assert run["blocked_task_ids"] == ["output"]
            assert not sync_db_session.query(ExecutionAttempt).filter_by(task_id="output").count()
        else:
            assert "source" not in next(inputs for step, inputs in calls if step == "output")
    finally:
        registry.unregister(DeliverableProbe.id)


@pytest.mark.asyncio
async def test_run_deliverables_are_validated_and_frozen(sync_db_session: Session) -> None:
    from flowvane.core.execution.runs import RunService
    from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository

    root = await TaskRepository(sync_db_session).create_task(name="Root")
    service = RunService(sync_db_session)
    with pytest.raises(ModuleError, match="belong to the run"):
        await service.ensure_run(root.id, required_output_ids=["other"])
    assert not sync_db_session.in_transaction()
    await service.ensure_run(root.id, required_output_ids=[root.id])
    with pytest.raises(ModuleError, match="already accepted"):
        await service.ensure_run(root.id, required_output_ids=["other"])
    assert (await service.start_run(root.id)).definition_snapshot["required_output_ids"] == [
        root.id
    ]


@pytest.mark.asyncio
async def test_retry_preserves_deliverables_outside_selected_branch(
    sync_db_session: Session,
) -> None:
    from flowvane.bridge.execution_modules import RunRetryModule
    from flowvane.core.execution.runs import RunService
    from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository

    repository = TaskRepository(sync_db_session)
    root = await repository.create_task(name="root", status="completed")
    output = await repository.create_task(
        name="output", parent_id=root.id, task_tree_id=root.id, status="failed"
    )
    diagnostic = await repository.create_task(
        name="diagnostic", parent_id=root.id, task_tree_id=root.id, status="failed"
    )
    prior = await RunService(sync_db_session).ensure_run(root.id, required_output_ids=[output.id])
    assert prior.status == "failed"

    receipt = await RunRetryModule(repository).execute(
        {"run_id": root.id, "idempotency_key": "retry-output", "task_ids": [diagnostic.id]}
    )
    derived = sync_db_session.get(WorkflowRun, receipt["run_id"])
    assert derived is not None
    assert output.id in receipt["task_mapping"]
    assert derived.definition_snapshot["required_output_ids"] == [
        receipt["task_mapping"][output.id]
    ]


@pytest.mark.asyncio
async def test_expired_dispatch_recovers_already_settled_deliverables(
    sync_db_session: Session,
) -> None:
    from flowvane.core.execution.dispatch import TaskDispatcher, accept_task
    from flowvane.core.execution.runs import RunService
    from flowvane.core.storage.session import session_factory_for
    from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository

    repository = TaskRepository(sync_db_session)
    root = await repository.create_task(name="root")
    auxiliary = await repository.create_task(
        name="auxiliary", parent_id=root.id, task_tree_id=root.id
    )
    await accept_task(sync_db_session, root.id, None, required_output_ids=[root.id])
    await RunService(sync_db_session).start_run(root.id)
    await repository.db.execute(
        update(TaskModel).where(TaskModel.id == root.id).values(status="completed")
    )
    await repository.db.execute(
        update(TaskModel).where(TaskModel.id == auxiliary.id).values(status="failed")
    )
    dispatch = sync_db_session.get(TaskDispatch, root.id)
    assert dispatch is not None
    dispatch.state = "running"
    dispatch.owner_token = "expired"
    dispatch.lease_expires_at = datetime.now(timezone.utc) - timedelta(seconds=1)
    sync_db_session.commit()

    await TaskDispatcher(session_factory_for(sync_db_session)).run_once()
    sync_db_session.expire_all()
    recovered_run = sync_db_session.get(WorkflowRun, root.id)
    recovered_dispatch = sync_db_session.get(TaskDispatch, root.id)
    assert recovered_run is not None and recovered_run.status == "completed"
    assert recovered_dispatch is not None and recovered_dispatch.state == "finished"


@pytest.mark.asyncio
async def test_required_output_cannot_refer_to_a_misfiled_child(sync_db_session: Session) -> None:
    from flowvane.core.execution.runs import RunService
    from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository

    repository = TaskRepository(sync_db_session)
    root = await repository.create_task(name="root", id="root", task_tree_id="root")
    other = await repository.create_task(name="other")
    child = await repository.create_task(name="child", parent_id=other.id, task_tree_id=root.id)
    with pytest.raises(ModuleError, match="inconsistent task tree"):
        await RunService(sync_db_session).ensure_run(root.id, required_output_ids=[child.id])


@pytest.mark.asyncio
@pytest.mark.parametrize("entrypoint", ["submit", "stream"])
@pytest.mark.parametrize("deliverable", [True, False])
async def test_async_runs_preserve_sibling_attempts_and_retry_state(
    tmp_path: Path, entrypoint: str, deliverable: bool
) -> None:
    import asyncio

    from sqlalchemy import select
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from flowvane.bridge.execution_modules import RunRetryModule, TaskSubmitModule
    from flowvane.bridge.task_modules import TaskExecuteModule
    from flowvane.core.base import BaseTask
    from flowvane.core.execution.dispatch import TaskDispatcher
    from flowvane.core.execution.task_creator import TaskCreator
    from flowvane.core.execution.task_manager import TaskManager
    from flowvane.core.extensions import get_registry
    from flowvane.core.storage.sqlalchemy.models import ExecutionAttempt
    from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository

    fail_source = deliverable
    calls: list[str] = []

    sessions: dict[str, object] = {}
    overlap = asyncio.Barrier(2)

    class AsyncDeliverableProbe(BaseTask):
        id = "async_deliverable_probe"
        name = "Async deliverable probe"
        description = "Exercise recorded calls and dependency propagation through AsyncSession"
        result_format = "envelope"

        async def execute(self, inputs: dict) -> dict:
            step = inputs["step"]
            calls.append(step)
            if step in {"source", "independent"} and step not in sessions:
                from flowvane.core.storage.context import get_hook_repository

                repository = get_hook_repository()
                assert repository is not None
                sessions[step] = repository.db.session
                await asyncio.wait_for(overlap.wait(), timeout=3)
            if step == "source" and fail_source:
                raise ValueError("Source failed")
            return {"result": step}

    registry = get_registry()
    registry.register(AsyncDeliverableProbe(), executor_class=AsyncDeliverableProbe, override=True)
    engine = create_async_engine(f"sqlite+aiosqlite:///{tmp_path / 'outputs.db'}")
    factory = async_sessionmaker(engine, expire_on_commit=False)
    try:
        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        async with factory() as session:
            repository = TaskRepository(session)
            definitions = [
                {
                    "id": step,
                    "name": step,
                    "parent_id": parent,
                    "priority": priority,
                    "inputs": {"step": step},
                    "params": {"executor_id": AsyncDeliverableProbe.id},
                    "max_attempts": 1,
                    **({"dependencies": ["source"]} if step == "output" else {}),
                }
                for step, parent, priority in (
                    ("root", None, 2),
                    ("source", "root", 2),
                    ("independent", "root", 2),
                    ("output", "root", 1),
                )
            ]
            await TaskCreator(session).create_task_tree_from_array(definitions)
            submission: dict[str, object] = {"task_id": "root"}
            if deliverable:
                submission["required_output_ids"] = ["output"]
            submit = TaskSubmitModule(repository)
            dispatcher = TaskDispatcher(factory)
            if entrypoint == "submit":
                await submit.execute(submission)
                await dispatcher.run_once()
            else:
                executor = TaskExecuteModule(TaskManager(session))
                events = [event async for event in executor.stream(submission, None)]
                assert events[-1]["type"] == "result"
                assert events[-1]["result"]["status"] == ("failed" if deliverable else "completed")

            run = await session.get(WorkflowRun, "root", populate_existing=True)
            assert sessions["source"] is not sessions["independent"]
            if not deliverable:
                expected = ["independent", "output", "root", "source"]
                assert sorted(calls) == expected
                assert run is not None and run.status == "completed"
                attempts = (await session.scalars(select(ExecutionAttempt))).all()
                assert sorted(record.task_id for record in attempts) == expected
                assert all(record.status == "completed" for record in attempts)
                return
            assert run is not None and run.status == "failed"
            blocked = await repository.get_task_by_id("output")
            assert blocked is not None and blocked.status == "blocked"
            assert blocked.error_info is not None
            assert blocked.error_info["upstream_task_ids"] == ["source"]
            assert sorted(calls) == ["independent", "root", "source"]
            assert (
                await session.scalar(
                    select(ExecutionAttempt.id).where(ExecutionAttempt.task_id == "output")
                )
                is None
            )

            fail_source = False
            retry = await RunRetryModule(repository).execute(
                {"run_id": "root", "idempotency_key": "recover-async-output"}
            )
            await submit.execute({"task_id": retry["run_id"]})
            await dispatcher.run_once()
            recovered = await session.get(WorkflowRun, retry["run_id"], populate_existing=True)
            output_id = retry["task_mapping"]["output"]
            output = await repository.get_task_by_id(output_id)
            assert recovered is not None and recovered.status == "completed"
            assert recovered.definition_snapshot["required_output_ids"] == [output_id]
            assert output is not None and output.result == "output"
    finally:
        await engine.dispose()
        registry.unregister(AsyncDeliverableProbe.id)


@pytest.mark.asyncio
@pytest.mark.parametrize("outputs", [None, ["merge"]])
async def test_submit_rejects_cross_root_dependencies_before_acceptance(
    sync_db_session: Session, outputs: list[str] | None
) -> None:
    from flowvane.core.execution.dispatch import accept_task
    from flowvane.core.execution.task_creator import TaskCreator

    await TaskCreator(sync_db_session).create_task_trees_from_array(
        [
            {"id": "a", "name": "a"},
            {"id": "b", "name": "b"},
            {"id": "merge", "name": "merge", "parent_id": "a", "dependencies": ["a", "b"]},
        ]
    )
    with pytest.raises(ModuleError, match="Dependencies must belong to the run"):
        await accept_task(sync_db_session, "a", None, required_output_ids=outputs)
    assert sync_db_session.get(WorkflowRun, "a") is None
    assert sync_db_session.get(TaskDispatch, "a") is None
    assert not sync_db_session.query(TaskModel).filter(TaskModel.run_id.isnot(None)).count()
