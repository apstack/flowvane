"""Read FlowVane settings with a fallback to their legacy spelling."""

import os
from typing import TypeVar, overload

Default = TypeVar("Default")


@overload
def get_environment(name: str) -> str | None: ...


@overload
def get_environment(name: str, default: Default) -> str | Default: ...


def get_environment(name: str, default: Default | None = None) -> str | Default | None:
    if name in os.environ:
        return os.environ[name]
    return os.environ.get("APFLOW_" + name.removeprefix("FLOWVANE_"), default)
