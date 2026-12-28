"""Validation shared by scheduled and directly submitted tasks."""

from sys import float_info


def validate_task_timeout(value: object) -> float:
    """Reject non-numeric and unbounded deadlines before invoking an executor."""
    if (
        isinstance(value, bool)
        or not isinstance(value, (float, int))
        or not 0 < value <= float_info.max
    ):
        raise ValueError("task_timeout must be a positive finite number of seconds")
    return value
