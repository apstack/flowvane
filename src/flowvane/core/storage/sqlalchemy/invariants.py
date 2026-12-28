"""Storage invariants shared by supported ORM write paths."""

from collections.abc import Mapping, Sequence
from typing import Any

from sqlalchemy import event, inspect, select, update
from sqlalchemy.engine import Engine
from sqlalchemy.orm import Session
from sqlalchemy.orm.attributes import set_committed_value
from sqlalchemy.sql import visitors
from sqlalchemy.sql.elements import BindParameter
from sqlalchemy.sql.dml import Insert, Update

_registered_models: set[type] = set()
TASK_TOPOLOGY_FIELDS = frozenset({"parent_id", "task_tree_id", "requires_submission"})
MANAGED_DEFINITION_FIELDS = {
    "id",
    "max_attempts",
    "backoff_strategy",
    "backoff_base_seconds",
    "placement_constraints",
    "execution_identity",
    "name",
    "parent_id",
    "task_tree_id",
    "user_id",
    "dependencies",
    "inputs",
    "params",
    "schemas",
    "priority",
    "origin_type",
    "original_task_id",
    "source_task_id",
    "result_snapshot_hash",
    "run_id",
    "schedule_type",
    "schedule_expression",
    "schedule_enabled",
    "token_budget",
    "budget_scope_id",
    "cost_policy",
}


def reject_task_topology_updates(fields: set[str]) -> None:
    from flowvane.core.execution.errors import ValidationError

    changes = fields & TASK_TOPOLOGY_FIELDS
    if changes:
        columns = ", ".join(sorted(changes))
        raise ValidationError(f"Persisted tasks cannot change {columns}; create a new tree")


def _protect_task_topology(session: Session, task_class: Any, task: Any, changed: set[str]) -> None:
    fields = sorted(changed & TASK_TOPOLOGY_FIELDS)
    if not fields:
        return
    # Loaded history can omit the old value after expiration or a detached merge.
    # Compare against the row using the synchronous connection inside the flush.
    identity = inspect(task).identity
    if identity is None:
        raise _unverified_topology("persisted task has no ORM identity")
    table = task_class.__table__
    stored = (
        session.connection()
        .execute(select(*(table.c[name] for name in fields)).where(table.c.id == identity[0]))
        .one()
    )
    reject_task_topology_updates(
        {name for name, value in zip(fields, stored) if getattr(task, name) != value}
    )
    for name, value in zip(fields, stored):
        set_committed_value(task, name, value)


def _unverified_topology(detail: str) -> Exception:
    from flowvane.core.execution.errors import ValidationError

    return ValidationError(f"Cannot verify task topology: {detail}")


def _assignment_fields(values: Any) -> set[str]:
    if isinstance(values, Mapping):
        columns = values.keys()
    elif isinstance(values, (list, tuple)) and all(
        isinstance(pair, (list, tuple)) and len(pair) == 2 for pair in values
    ):
        columns = [key for key, _ in values]
    else:
        raise _unverified_topology("unrecognized SQLAlchemy SET assignments")
    names = {getattr(column, "key", column) for column in columns}
    if any(not isinstance(name, str) for name in names):
        raise _unverified_topology("unrecognized SQLAlchemy SET column")
    return names


def _insert_conflict_fields(statement: Insert) -> set[str]:
    clause = getattr(statement, "_post_values_clause", None)
    if clause is None or getattr(clause, "__visit_name__", None) == "on_conflict_do_nothing":
        return set()
    return _assignment_fields(getattr(clause, "update_values_to_set", None))


def _update_fields(statement: Update) -> set[str]:
    # SQLAlchemy 2.0 and 2.1 store ordered SET assignments differently.
    values = getattr(statement, "_ordered_values", None)
    if values is None:
        values = getattr(statement, "_values", None)
    return _assignment_fields(values) if values is not None else set()


def _verify_statement_layout(task_class: Any) -> None:
    """Check the installed version can expose topology SET keys before registering guards."""
    from sqlalchemy.dialects.postgresql import insert as postgresql_insert
    from sqlalchemy.dialects.sqlite import insert as sqlite_insert

    table = task_class.__table__
    probes = [
        _update_fields(update(table).values(parent_id=None)),
        _update_fields(update(table).ordered_values((table.c.parent_id, None))),
        *(
            _insert_conflict_fields(
                insert(table).on_conflict_do_update(
                    index_elements=[table.c.id], set_={"parent_id": None}
                )
            )
            for insert in (sqlite_insert, postgresql_insert)
        ),
    ]
    if any(fields != {"parent_id"} for fields in probes):
        raise _unverified_topology("unsupported SQLAlchemy statement layout")


def _protect_statement_topology(
    statement: Any,
    parameter_sets: Sequence[Mapping[str, Any]],
    parameters: Mapping[str, Any],
    task_class: Any,
) -> None:
    if not isinstance(statement, (Insert, Update)):
        return
    table = getattr(statement.table, "original", statement.table)
    if getattr(table, "fullname", None) != task_class.__table__.fullname:
        return
    if isinstance(statement, Insert):
        reject_task_topology_updates(_insert_conflict_fields(statement))
        return
    fields = _update_fields(statement)
    # ORM flush and bulk APIs can supply SET columns through execution parameters.
    parameter_fields = set(parameters)
    for row in parameter_sets:
        parameter_fields.update(row)
    parameter_fields &= TASK_TOPOLOGY_FIELDS
    if parameter_fields:
        parameter_fields.difference_update(
            element.key
            for element in visitors.iterate(statement)
            if isinstance(element, BindParameter)
        )
    reject_task_topology_updates(fields | parameter_fields)


def definition_mutation_allowed(run_id: str | None, fields: set[str]) -> bool:
    """Only the active engine may materialize execution inputs and model selection."""
    changes = fields & MANAGED_DEFINITION_FIELDS
    if not changes:
        return True
    from flowvane.core.execution.context import execution_context

    context = execution_context.get()
    data = getattr(context, "data", {})
    return changes <= {"inputs", "params"} and data.get("run_id") == run_id


def protect_archived_tasks(
    session: Session, task_class: Any, archive_origin: str, run_class: Any
) -> None:
    """Keep a frozen row immutable even when a supported writer uses ORM state."""
    from flowvane.core.execution.errors import ValidationError

    _protect_run_history(session, run_class)
    _protect_archive_parents(session, task_class, archive_origin, run_class)

    for task in session.dirty.union(session.deleted):
        if not isinstance(task, task_class):
            continue
        state = inspect(task)
        changed = {
            column.key
            for column in state.mapper.column_attrs
            if state.attrs[column.key].history.has_changes()
        } - {"has_references", "updated_at"}
        _protect_task_topology(session, type(task), task, changed)
        changed -= TASK_TOPOLOGY_FIELDS
        if not changed and task not in session.deleted:
            continue
        identifier = str(state.identity[0]) if state.identity else str(task.id)
        stored_origin = _locked_origin(session, type(task), identifier)
        if stored_origin == archive_origin:
            raise ValidationError(f"Archived task {task.id} is immutable; copy it before editing")
        frozen, terminal_run, run_id = _frozen_history(session, type(task), identifier, run_class)
        billing_fields = {"token_usage", "actual_cost_usd", "estimated_cost_usd"}
        if frozen or terminal_run and (changed - billing_fields or task in session.deleted):
            raise ValidationError(f"Historical task {task.id} is immutable; derive a new run")
        if run_id is not None and (
            task in session.deleted or not definition_mutation_allowed(run_id, changed)
        ):
            raise ValidationError(f"Run task {task.id} definition is immutable")


def _protect_run_history(session: Session, run_class: Any) -> None:
    """A caller cannot rewrite the accepted definition or reopen terminal history."""
    from flowvane.core.execution.errors import ValidationError

    immutable = {
        "id",
        "root_task_id",
        "user_id",
        "definition_snapshot",
        "definition_hash",
        "retry_of_run_id",
        "created_at",
    }
    for run in session.dirty.union(session.deleted):
        if not isinstance(run, run_class):
            continue
        state = inspect(run)
        changed = {
            column.key
            for column in run.__table__.columns
            if state.attrs[column.key].history.has_changes()
        }
        identifier = state.identity[0] if state.identity else run.id
        status = (
            session.connection()
            .execute(select(run_class.status).where(run_class.id == identifier).with_for_update())
            .scalar_one_or_none()
        )
        terminal = status in {"completed", "failed", "cancelled", "reconciliation_required"}
        if run in session.deleted or changed & immutable or terminal and changed:
            raise ValidationError(f"Run {identifier} history is immutable")


def _protect_archive_parents(
    session: Session, task_class: Any, archive_origin: str, run_class: Any
) -> None:
    """Adding or removing a node cannot change a frozen parent's structure."""
    from flowvane.core.execution.errors import ValidationError

    changed = session.new.union(session.dirty).union(session.deleted)
    pending = {str(task.id): task for task in changed if isinstance(task, task_class)}
    for task in session.new.union(session.deleted):
        if not isinstance(task, task_class):
            continue
        history = inspect(task).attrs.parent_id.history
        parent_ids = {str(parent) for parent in history.deleted if parent is not None}
        if task.parent_id is not None:
            parent_ids.add(str(task.parent_id))
        for parent_id in sorted(parent_ids):
            parent = pending.get(parent_id)
            if parent is not None and parent.origin_type == archive_origin:
                raise ValidationError(f"Archived task {parent_id} cannot change children")
            if _locked_origin(session, type(task), parent_id) == archive_origin:
                raise ValidationError(f"Archived task {parent_id} cannot change children")
            frozen, terminal_run, run_id = _frozen_history(
                session, type(task), parent_id, run_class
            )
            if frozen or terminal_run or run_id is not None:
                raise ValidationError(f"Historical task {parent_id} cannot change children")


def _frozen_history(
    session: Session, task_class: Any, task_id: str, run_class: Any
) -> tuple[bool, bool, str | None]:
    """Read persisted markers so changing a marker cannot bypass immutability."""

    row = (
        session.connection()
        .execute(
            select(task_class.result_snapshot_hash, run_class.status, run_class.id)
            .outerjoin(run_class, run_class.id == task_class.run_id)
            .where(task_class.id == task_id)
        )
        .first()
    )
    if row is None:
        return False, False, None
    return (
        row[0] is not None,
        row[1]
        in {
            "completed",
            "failed",
            "cancelled",
            "reconciliation_required",
        },
        row[2],
    )


def _locked_origin(session: Session, task_class: Any, task_id: str) -> str | None:
    connection = session.connection()
    if connection.dialect.name == "sqlite":
        connection.execute(
            update(task_class)
            .where(task_class.id == task_id)
            .values(updated_at=task_class.updated_at)
        )
    return connection.execute(
        select(task_class.origin_type).where(task_class.id == task_id).with_for_update()
    ).scalar_one_or_none()


def register_storage_invariants(task_class: Any, archive_origin: str, run_class: Any) -> None:
    """Install one listener for normal and AsyncSession-backed ORM writes."""
    if task_class in _registered_models:
        return

    def protect(session: Session, flush_context: Any, instances: Any) -> None:
        from flowvane.core.execution.deadlines import validate_timeout_override

        for task in session.new.union(session.dirty):
            if isinstance(task, task_class) and inspect(task).attrs.params.history.has_changes():
                validate_timeout_override(task.params)
        protect_archived_tasks(session, task_class, archive_origin, run_class)

    def protect_statement(
        connection: Any,
        statement: Any,
        parameter_sets: Sequence[Mapping[str, Any]],
        parameters: Mapping[str, Any],
        execution_options: Mapping[str, Any],
    ) -> None:
        _protect_statement_topology(statement, parameter_sets, parameters, task_class)

    _verify_statement_layout(task_class)
    event.listen(Session, "before_flush", protect)
    event.listen(Engine, "before_execute", protect_statement)
    _registered_models.add(task_class)
