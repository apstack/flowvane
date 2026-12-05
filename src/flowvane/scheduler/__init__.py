"""
FlowVane Scheduler

This module provides task scheduling capabilities for FlowVane, including:
- Internal scheduler: Built-in scheduler using APScheduler for standalone deployment
- External gateway: Integration with external schedulers (Webhook, iCal export)

Usage:
    # Internal scheduler
    from flowvane.scheduler import InternalScheduler
    scheduler = InternalScheduler()
    await scheduler.start()

    # iCal export
    from flowvane.scheduler.gateway import ICalExporter
    exporter = ICalExporter()
    ical_content = await exporter.export_tasks(user_id="user123")
"""

from flowvane.scheduler.base import BaseScheduler, SchedulerState
from flowvane.scheduler.internal import InternalScheduler

__all__ = [
    "BaseScheduler",
    "SchedulerState",
    "InternalScheduler",
]
