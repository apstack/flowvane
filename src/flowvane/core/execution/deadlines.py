"""Validation shared by scheduled and directly submitted tasks."""

from sys import float_info

from flowvane.core.execution.errors import ValidationError


class InvalidTaskParameters(ValidationError):
    """A stored task needs correction before its schedule can run."""


def validate_task_timeout(value: object) -> float:
    """Reject non-numeric and unbounded deadlines before invoking an executor."""
    if (
        isinstance(value, bool)
        or not isinstance(value, (float, int))
        or not 0 < value <= float_info.max
    ):
        raise ValueError("task_timeout must be a positive finite number of seconds")
    return value


def validate_timeout_override(params: object) -> None:
    """Validate the optional orchestration deadline without changing executor parameters."""
    if params is None:
        return
    if not isinstance(params, dict):
        raise InvalidTaskParameters("Task params must be an object")
    if "task_timeout" in params:
        try:
            validate_task_timeout(params["task_timeout"])
        except ValueError as exc:
            raise InvalidTaskParameters(str(exc)) from exc
