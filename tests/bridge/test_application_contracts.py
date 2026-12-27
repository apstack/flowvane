"""Exercise selected application services and discovered executor contracts."""

from typing import Any
import pytest
from apcore_kit.core import ModuleAnnotations
from apcore_kit.core.errors import ModuleError
from sqlalchemy.orm import Session

from flowvane.app import create_app
from flowvane.bridge.scanner_bridge import discover_executor_modules
from flowvane.core.base import BaseTask
from flowvane.core.execution.task_executor import TaskExecutor
from flowvane.core.extensions import get_registry
from flowvane.core.storage.session import session_factory_for
from flowvane.governance.policy import CostPolicy, PolicyAction


def test_second_app_keeps_first_app_services() -> None:
    first = create_app("sqlite:///:memory:")
    first.session.info["private"] = "not inherited"
    second = create_app("sqlite:///:memory:")
    try:
        with first.session_factory() as a, second.session_factory() as b:
            assert "private" not in a.info
            with session_factory_for(a)() as branch:
                services = TaskExecutor()._build_execution_components(branch)
                other = TaskExecutor()._build_execution_components(b)
                assert services["policy_engine"] is not other["policy_engine"]
                assert services["circuit_breaker_registry"] is not other["circuit_breaker_registry"]
                assert services["policy_engine"] is first.policy_engine
                first.policy_engine.register_policy(CostPolicy("strict", PolicyAction.BLOCK, 1))
                assert other["policy_engine"].get_policy("strict") is None
    finally:
        for app in (first, second):
            assert isinstance(app.session, Session)
            app.session.close()


@pytest.mark.asyncio
async def test_service_drafts_and_schema() -> None:
    app = create_app("sqlite:///:memory:")
    create = app.registry.get("flowvane.task.create")
    assert create is not None
    definition = app.registry.get_definition("flowvane.task.create")
    assert definition is not None
    fields = definition.input_schema["properties"]
    assert not {"parent_id", "dependencies"}.intersection(fields)
    root = await create.execute({"name": "root", "idempotency_key": "receipt"})
    for item in ({"parent_id": root["id"]}, {"dependencies": [{"id": root["id"]}]}):
        with pytest.raises(ModuleError, match="create_tree"):
            await create.execute({"name": "child", **item})
    tree = app.registry.get("flowvane.task.create_tree")
    assert tree is not None
    result = await tree.execute({"tasks": [{"name": "other", "requires_submission": False}]})
    for task_id in [root["id"], result["root_task_id"]]:
        task = await app.task_repository.get_task_by_id(task_id)
        assert task is not None and task.requires_submission is True
    assert isinstance(app.session, Session)
    app.session.close()


@pytest.mark.asyncio
async def test_override_replaces_discovered_builtin() -> None:
    class Replacement(BaseTask):
        id = "aggregate_results_executor"
        name = "Replacement"
        description = "Replacement implementation"
        annotations = ModuleAnnotations(readonly=True, idempotent=True, open_world=False)

        async def execute(self, inputs: dict[str, Any]) -> dict[str, Any]:
            return {"replaced": True}

    registry = get_registry()
    original = registry.get_by_id(Replacement.id)
    original_class = registry.get_executor_class(Replacement.id)
    assert original is not None
    try:
        registry.register(Replacement(), executor_class=Replacement, override=True)
        adapters = [a for a in discover_executor_modules() if a.executor_id == Replacement.id]
        assert len(adapters) == 1
        assert adapters[0].description == Replacement.description
        assert adapters[0].annotations.idempotent
        app = create_app("sqlite:///:memory:")
        assert isinstance(app.session, Session)
        with app.session:
            inspect = app.registry.get("flowvane.executor.capabilities")
            assert inspect
            contract = await inspect.execute({"executor_id": Replacement.id})
            assert contract["idempotent"] is True
        assert await adapters[0].execute({}) == {"replaced": True}
    finally:
        registry.register(original, executor_class=original_class, override=True)
