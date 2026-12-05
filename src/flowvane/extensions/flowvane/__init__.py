"""
FlowVane API executor

This feature provides capabilities to call other FlowVane API instances.
Useful for distributed task execution, service orchestration, and load balancing.
"""

from flowvane.extensions.flowvane.api_executor import FlowVaneApiExecutor

__all__ = ["FlowVaneApiExecutor"]
