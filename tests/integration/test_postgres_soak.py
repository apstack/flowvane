"""Opt-in fault drill. Only terminate processes created by this test."""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import logging
import os
from pathlib import Path
import signal
import subprocess
import sys
from time import monotonic, sleep
from typing import Any

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from flowvane.core.distributed.config import lease_clock
from flowvane.core.storage.sqlalchemy.models import (
    ClusterLeader,
    DistributedNode,
    ExecutionAttempt,
    TaskEvent,
    TaskLease,
    TaskModel,
    WorkflowRun,
)
from tests.integration.postgres_helpers import postgres_session

pytestmark = [pytest.mark.integration, pytest.mark.slow, pytest.mark.timeout(0)]
Process = subprocess.Popen[bytes]


def _serve() -> None:
    from flowvane.cli import worker
    from flowvane.core.base import BaseTask
    from flowvane.core.extensions import get_registry

    class SlowProbe(BaseTask):
        id = "soak_wait"
        name = "Wait for interruption"
        description = "Block a synthetic invocation until the test kills this worker."
        result_format = "envelope"

        async def execute(self, inputs: dict[str, Any]) -> dict[str, Any]:
            await asyncio.sleep(60)
            return {"result": {"finished": True}}

    get_registry().register(SlowProbe(), executor_class=SlowProbe, override=True)
    worker.main(
        args=["--db", os.environ["DRILL_DATABASE"], "--node-id", sys.argv[1], "--scheduler"]
    )


def _spawn(url: str, name: str, directory: Path) -> Process:
    env = dict(
        os.environ,
        DRILL_DATABASE=url,
        FLOWVANE_NODE_ROLE="auto",
        FLOWVANE_LEADER_LEASE="5",
        FLOWVANE_LEADER_RENEW="1",
        FLOWVANE_LEASE_DURATION="5",
        FLOWVANE_LEASE_CLEANUP_INTERVAL="1",
        FLOWVANE_HEARTBEAT_INTERVAL="1",
        FLOWVANE_POLL_INTERVAL="1",
        FLOWVANE_MAX_PARALLEL_TASKS="6",
        FLOWVANE_SCHEDULER_POLL_INTERVAL="1",
        FLOWVANE_LOG_LEVEL="WARNING",
    )
    with (directory / f"{name}.log").open("ab") as output:
        return subprocess.Popen(
            [sys.executable, "-m", "tests.integration.test_postgres_soak", name],
            env=env,
            stdout=output,
            stderr=subprocess.STDOUT,
        )


@contextmanager
def _nodes(url: str, directory: Path) -> Iterator[dict[str, Process]]:
    nodes: dict[str, Process] = {}
    try:
        for i in range(4):
            name = f"soak-{i}"
            nodes[name] = _spawn(url, name, directory)
        yield nodes
    finally:
        for child in nodes.values():
            if child.poll() is None:
                child.send_signal(signal.SIGINT)
        for child in nodes.values():
            try:
                child.wait(timeout=8)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


def _wait(session: Session, ready: Callable[[], bool], timeout: int = 25) -> None:
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if ready():
            session.rollback()
            return
        session.rollback()
        sleep(0.2)
    pytest.fail(f"Cluster did not converge within {timeout}s")


def _leader(session: Session) -> str | None:
    return session.scalar(
        select(ClusterLeader.node_id).where(ClusterLeader.expires_at > lease_clock(session))
    )


def _interrupt(session: Session, nodes: dict[str, Process], url: str, directory: Path) -> None:
    _wait(
        session,
        lambda: session.scalar(select(func.count()).select_from(DistributedNode)) == len(nodes)
        and _leader(session) is not None,
    )
    leader = _leader(session)
    assert leader
    owner = next(name for name in nodes if name != leader)
    session.add(
        TaskModel.create(
            {
                "id": "interrupted",
                "name": "slow",
                "params": {"executor_id": "soak_wait"},
                "placement_constraints": {"allowed_nodes": [owner]},
                "max_attempts": 1,
            }
        )
    )
    session.commit()
    _wait(session, lambda: session.scalar(select(ExecutionAttempt.status)) == "running")
    nodes[owner].kill()
    nodes[owner].wait()
    _wait(session, lambda: session.scalar(select(WorkflowRun.status)) == "reconciliation_required")
    assert session.scalar(select(ExecutionAttempt.status)) == "unknown"
    _wait(
        session,
        lambda: session.scalar(
            select(TaskEvent.node_id).where(TaskEvent.event_type == "task_reconciliation_required")
        )
        == owner,
    )
    nodes[owner] = _spawn(url, owner, directory)
    _replace_leader(session, nodes, url, directory, leader)


def _replace_leader(
    session: Session, nodes: dict[str, Process], url: str, directory: Path, leader: str
) -> None:
    nodes[leader].kill()
    nodes[leader].wait()
    due = datetime.now(timezone.utc) - timedelta(seconds=1)
    session.add(
        TaskModel.create(
            {
                "id": "once",
                "name": "due",
                "params": {"executor_id": "aggregate_results_executor"},
                "inputs": {"probe": 1},
                "schedule_type": "once",
                "schedule_enabled": True,
                "schedule_expression": due.isoformat(),
                "next_run_at": due,
            }
        )
    )
    session.commit()
    _wait(session, lambda: _leader(session) not in (None, leader))
    nodes[leader] = _spawn(url, leader, directory)
    _wait(
        session,
        lambda: session.scalar(select(TaskModel.status).where(TaskModel.original_task_id == "once"))
        == "completed",
    )


def _sample(session: Session, submitted: int) -> None:
    """Measure latency from persisted creation to completion, including queue time."""
    summary = session.execute(
        select(func.count(), func.count(func.distinct(TaskEvent.node_id))).where(
            TaskEvent.event_type == "task_completed", TaskEvent.task_id.like("load-%")
        )
    ).one()
    elapsed = func.extract("epoch", TaskModel.completed_at - TaskModel.created_at)
    p95 = session.scalar(
        select(func.percentile_cont(0.95).within_group(elapsed)).where(
            TaskModel.id.like("load-%"), TaskModel.status == "completed"
        )
    )
    logging.getLogger(__name__).info(
        "submitted=%d completion_events=%d workers=%d p95_seconds=%s",
        submitted,
        summary[0],
        summary[1],
        p95,
    )
    session.rollback()


def _load(session: Session, seconds: int, rate: int) -> None:
    start = monotonic()
    for tick in range(seconds):
        for index in range(rate):
            session.add(
                TaskModel.create(
                    {
                        "id": f"load-{tick}-{index}",
                        "name": "aggregate",
                        "inputs": {"item": tick},
                        "params": {"executor_id": "aggregate_results_executor"},
                        "max_attempts": 1,
                    }
                )
            )
        session.commit()
        if (tick + 1) % 60 == 0:
            _sample(session, (tick + 1) * rate)
        sleep(max(0, start + tick + 1 - monotonic()))
    expected = seconds * rate + 1
    _wait(
        session,
        lambda: session.scalar(
            select(func.count()).select_from(WorkflowRun).where(WorkflowRun.status == "completed")
        )
        == expected
        and session.scalar(select(func.count()).select_from(TaskLease)) == 0,
        timeout=120,
    )
    _sample(session, seconds * rate)
    assert session.scalar(select(func.count()).select_from(ExecutionAttempt)) == expected + 1
    assert (
        session.scalar(select(func.count(func.distinct(ExecutionAttempt.task_id)))) == expected + 1
    )
    assert (
        session.scalar(
            select(func.count()).select_from(TaskModel).where(TaskModel.original_task_id == "once")
        )
        == 1
    )
    assert (
        session.scalar(
            select(func.count())
            .select_from(ExecutionAttempt)
            .where(ExecutionAttempt.status == "completed")
        )
        == expected
    )


def test_postgres_process_loss_and_soak(postgres_database_url: str, tmp_path: Path) -> None:
    seconds = int(os.environ.get("FLOWVANE_SOAK_SECONDS", "600"))
    rate = int(os.environ.get("FLOWVANE_SOAK_RATE", "6"))
    assert seconds > 0 and rate > 0
    with (
        postgres_session(postgres_database_url) as session,
        _nodes(postgres_database_url, tmp_path) as nodes,
    ):
        _interrupt(session, nodes, postgres_database_url, tmp_path)
        _load(session, seconds, rate)
        assert all(node.poll() is None for node in nodes.values())


if __name__ == "__main__":
    _serve()
