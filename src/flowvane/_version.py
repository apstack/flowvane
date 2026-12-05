"""Read the installed FlowVane version without importing the application."""

from importlib.metadata import PackageNotFoundError, version

try:
    __version__ = version("flowvane")
except PackageNotFoundError:
    __version__ = "unknown"
