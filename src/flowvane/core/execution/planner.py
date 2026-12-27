"""Deterministic dependency planning for admission, inspection and execution."""

from __future__ import annotations

from collections import defaultdict
from graphlib import CycleError, TopologicalSorter

from apcore_kit.core.errors import ModuleError

from flowvane.core.storage.sqlalchemy.models import TaskModel
from flowvane.core.task_status import TaskStatus


def _prepare(graph: TopologicalSorter[str]) -> None:
    try:
        graph.prepare()
    except CycleError as error:
        raise ModuleError(
            code="INVALID_INPUT", message="Run dependencies contain a cycle"
        ) from error


def _dependency_graph(tasks: dict[str, TaskModel]) -> tuple[TopologicalSorter[str], set[str]]:
    """Validate every edge. Optional inputs without wait_for never hold up a consumer."""
    all_edges: TopologicalSorter[str] = TopologicalSorter()
    ordering: TopologicalSorter[str] = TopologicalSorter()
    has_optional = False
    sources: set[str] = set()
    for task in tasks.values():
        ordering.add(task.id)
        for edge in task.dependencies or []:
            source = edge.get("id") if isinstance(edge, dict) else edge
            if not isinstance(source, str) or source not in tasks:
                raise ModuleError(
                    code="INVALID_INPUT", message="Dependencies must belong to the run"
                )
            all_edges.add(task.id, source)
            if isinstance(edge, dict):
                if not isinstance(edge.get("required", True), bool) or (
                    "wait_for" in edge and edge["wait_for"] != "terminal"
                ):
                    raise ModuleError(code="INVALID_INPUT", message="Invalid dependency condition")
                if not edge.get("required", True) and "wait_for" not in edge:
                    has_optional = True
                    continue
            ordering.add(task.id, source)
            sources.add(source)
    if has_optional:
        _prepare(all_edges)
    _prepare(ordering)
    return ordering, sources


def plan_run(tasks: list[TaskModel]) -> list[list[str]]:
    """Group ready nodes by priority, reconsidering newly unblocked work after each batch."""
    by_id = {task.id: task for task in tasks}
    if len(by_id) != len(tasks):
        raise ModuleError(code="INVALID_INPUT", message="Duplicate task ID in run")
    graph, sources = _dependency_graph(by_id)
    roots = [task.id for task in tasks if task.parent_id is None]
    # Preserve the final aggregation step for a standalone structural root.
    # A root producing inputs for descendants must instead run in DAG order.
    final_root = roots[0] if len(roots) == 1 and roots[0] not in sources else None
    ready: dict[int, list[str]] = defaultdict(list)
    batches: list[list[str]] = []
    while graph.is_active():
        for identifier in graph.get_ready():
            priority = 4 if identifier == final_root else by_id[identifier].priority
            ready[priority if priority is not None else 1].append(identifier)
        batch = ready.pop(min(ready))
        batch.sort()
        batches.append(batch)
        graph.done(*batch)
    return batches


def dependency_blockers(task: TaskModel, sources: dict[str, TaskModel]) -> list[tuple[str, str]]:
    """Return unsatisfied edge states for both execution and read-only inspection."""
    unmet: list[tuple[str, str]] = []
    for dependency in task.dependencies or []:
        edge = dependency if isinstance(dependency, dict) else {"id": dependency}
        required = edge.get("required", True)
        if not required and edge.get("wait_for") != "terminal":
            continue
        source = sources.get(edge["id"])
        if source is None:
            state = "missing"
        elif (source.error_info or {}).get("delivery_state") == "unknown":
            state = "unknown"
        elif source.status == TaskStatus.COMPLETED or (
            not required and TaskStatus.is_terminal(source.status)
        ):
            continue
        else:
            state = source.status
        unmet.append((edge["id"], state))
    return unmet
