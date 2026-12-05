"""
FlowVane API executor

This feature provides capabilities to call other FlowVane API instances.
Useful for distributed task execution, service orchestration, and load balancing.
"""

from apflow.extensions.apflow.api_executor import ApFlowApiExecutor

__all__ = ["ApFlowApiExecutor"]
