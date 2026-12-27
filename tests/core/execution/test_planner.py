"""Run planning uses the declared DAG, including cross-level priority and fan-in."""

import pytest
from sqlalchemy.orm import Session
from apcore_kit.core.errors import ModuleError

from flowvane.core.execution.planner import dependency_blockers, plan_run
from flowvane.core.storage.sqlalchemy.models import TaskModel


@pytest.mark.parametrize("size", [100, 1000, 10000])
def test_plan_run_handles_deep_and_wide_graphs(size: int) -> None:
    tasks = [
        TaskModel(id=str(i), dependencies=[str(i + 1)] if i + 1 < size else []) for i in range(size)
    ]
    assert plan_run(tasks) == [[str(i)] for i in reversed(range(size))]
    for task in tasks:
        task.dependencies = []
    assert plan_run(tasks) == [sorted(task.id for task in tasks)]


def test_plan_run_reconsiders_urgent_fan_in_before_lower_priorities() -> None:
    tasks = [
        TaskModel(id="a", priority=1, parent_id="later"),
        TaskModel(id="b", priority=1, parent_id="a"),
        TaskModel(id="aggregate", parent_id="later", priority=0, dependencies=["b", {"id": "a"}]),
        TaskModel(id="later", priority=3),
    ]
    assert plan_run(tasks) == [["a", "b"], ["aggregate"], ["later"]]


def test_plan_run_only_waits_for_optional_edges_with_terminal_condition() -> None:
    tasks = [
        TaskModel(id="source", priority=3),
        TaskModel(id="observer", priority=1, dependencies=[{"id": "source", "required": False}]),
        TaskModel(
            id="after",
            priority=1,
            dependencies=[{"id": "source", "required": False, "wait_for": "terminal"}],
        ),
    ]
    assert plan_run(tasks) == [["observer"], ["source"], ["after"]]


@pytest.mark.parametrize("edge", ["b", {"id": "b", "required": False}])
def test_plan_run_rejects_cycles_including_optional_references(edge: str | dict) -> None:
    with pytest.raises(ModuleError, match="cycle"):
        plan_run([TaskModel(id="a", dependencies=[edge]), TaskModel(id="b", dependencies=["a"])])


@pytest.mark.asyncio
async def test_plan_runs_fan_in_once_without_scanning_the_tree_after_each_step(
    sync_db_session: Session,
) -> None:
    from unittest.mock import AsyncMock, patch
    from flowvane.core.execution.task_creator import TaskCreator
    from flowvane.core.execution.task_executor import TaskExecutor
    from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository

    params = {"executor_id": "aggregate_results_executor"}
    tree = await TaskCreator(sync_db_session).create_task_tree_from_array(
        [
            {"id": "merge", "name": "Merge", "params": params, "dependencies": ["a", "b"]},
            {"id": "a", "name": "A", "params": params, "parent_id": "merge", "inputs": {"one": 1}},
            {"id": "b", "name": "B", "params": params, "parent_id": "a", "inputs": {"two": 2}},
        ]
    )
    with patch.object(TaskRepository, "get_completed_tasks_by_id", new_callable=AsyncMock) as scan:
        await TaskExecutor().execute_task_by_id("merge", db_session=sync_db_session)
        scan.assert_not_awaited()
    assert tree.task.status == "completed"
    assert set(tree.task.result["results"]) == {"a", "b"}


@pytest.mark.parametrize("structure", ["wide", "deep"])
def test_creator_indexes_structure_and_validates_deep_dependencies(
    sync_db_session: Session, structure: str
) -> None:
    from flowvane.core.execution.task_creator import TaskCreator

    creator = TaskCreator(sync_db_session)
    size = 2000
    definitions = [
        {
            "id": str(i),
            "name": f"task-{i}",
            "parent_id": str(i - 1 if structure == "deep" else 0) if i else None,
            "dependencies": [str(i + 1)] if i + 1 < size else [],
        }
        for i in range(size)
    ]
    models = creator.task_dicts_to_task_models(definitions)
    assert all(task.task_tree_id == "0" for task in models)
    (root,) = creator.build_task_trees_from_task_models(models)
    if structure == "wide":
        assert [child.task for child in root.children] == models[1:]
    else:
        for model in models[1:]:
            (root,) = root.children
            assert root.task is model
    definitions[-1]["dependencies"] = ["0"]
    with pytest.raises(ValueError, match="Circular dependency detected"):
        creator.task_dicts_to_task_models(definitions)


@pytest.mark.parametrize("edge", [{"id": "a", "required": 1}, {"id": "a", "wait_for": "any"}])
def test_plan_rejects_invalid_conditions(edge: dict[str, object]) -> None:
    with pytest.raises(ModuleError, match="condition"):
        plan_run([TaskModel(id="a"), TaskModel(id="b", dependencies=[edge])])


def test_plan_rejects_duplicate_ids() -> None:
    with pytest.raises(ModuleError, match="Duplicate"):
        plan_run([TaskModel(id="a"), TaskModel(id="a")])


def test_blockers_distinguish_unconfirmed_and_terminal_dependencies() -> None:
    task = TaskModel(
        id="consumer",
        dependencies=[
            "lost",
            "failed",
            "complete",
            {"id": "optional", "required": False},
            {"id": "ended", "required": False, "wait_for": "terminal"},
            {"id": "unconfirmed", "required": False, "wait_for": "terminal"},
        ],
    )
    sources = {
        "failed": TaskModel(id="failed", status="failed"),
        "complete": TaskModel(id="complete", status="completed"),
        "ended": TaskModel(id="ended", status="cancelled"),
        "unconfirmed": TaskModel(
            id="unconfirmed", status="failed", error_info={"delivery_state": "unknown"}
        ),
    }
    assert dependency_blockers(task, sources) == [
        ("lost", "missing"),
        ("failed", "failed"),
        ("unconfirmed", "unknown"),
    ]
