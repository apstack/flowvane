"""Compatibility exports for the former base package name."""

from typing import Any

import flowvane as _flowvane
from flowvane import __all__ as __all__


def __getattr__(name: str) -> Any:
    if name in __all__:
        return getattr(_flowvane, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(__all__))
