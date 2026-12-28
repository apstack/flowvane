"""
Internal Scheduler Implementation

Built-in scheduler for FlowVane that polls for due tasks and fires them
in-process against the database. Uses asyncio for lightweight scheduling
without external dependencies.

Each dispatch commits a fresh pending run together with its schedule update.
The polling loop carries the observed slot through the concurrency queue and
verifies it under a database lock. A leader leaves the committed instance for
distributed workers. A standalone scheduler executes it locally.
"""

from __future__ import annotations

import asyncio
import hashlib
from datetime import datetime, timezone, timedelta
from typing import TYPE_CHECKING, Any, Callable, Dict, List, Optional, Set

if TYPE_CHECKING:
    from sqlalchemy.ext.asyncio import AsyncSession
    from sqlalchemy.orm import Session
    from sqlalchemy_session_proxy import SqlalchemySessionProxy

    from flowvane.core.storage.sqlalchemy.models import TaskModel
    from flowvane.core.execution.task_creator import TaskCreator

from flowvane.core.execution.deadlines import (
    InvalidTaskParameters,
    validate_task_timeout,
    validate_timeout_override,
)
from flowvane.scheduler.base import (
    BaseScheduler,
    SchedulerConfig,
    SchedulerState,
    SchedulerStats,
)
from flowvane.logger import get_logger

logger = get_logger(__name__)


def scheduled_dispatch_key(definition: Any) -> Optional[str]:
    """Deterministic idempotency key for one scheduled occurrence.

    Derived from the definition id and its due slot time (``next_run_at``), so
    duplicate dispatches of the SAME slot — e.g. during a leader handoff where two
    nodes briefly both dispatch — produce run instances carrying the SAME key. The
    business/executor layer can then dedupe (unique constraint / optimistic lock)
    and stay effectively-once. Returns None when there is no scheduled slot (an
    ad-hoc fire has nothing to dedupe on, so each run should be distinct).
    """
    next_run_at = getattr(definition, "next_run_at", None)
    if next_run_at is None:
        return None
    digest = hashlib.sha256(f"{definition.id}|{next_run_at.isoformat()}".encode()).hexdigest()
    return f"sched-{digest}"


async def _holds_leader_lease(db: SqlalchemySessionProxy, token: str) -> bool:
    """Fence the last write with the elected generation until commit."""
    from sqlalchemy import select
    from flowvane.core.distributed.config import lease_clock
    from flowvane.core.storage.sqlalchemy.models import ClusterLeader

    leader = await db.execute(
        select(ClusterLeader.node_id)
        .where(
            ClusterLeader.leader_id == "singleton",
            ClusterLeader.lease_token == token,
            ClusterLeader.expires_at > lease_clock(db.session),
        )
        .with_for_update(read=True)
    )
    return leader.first() is not None


async def _stage_occurrence(
    creator: TaskCreator, definition: TaskModel, key: str | None, task_timeout: float
) -> str:
    """Snapshot effective deadlines on the clone for both local and remote execution."""
    tree = await creator.instantiate_scheduled_run(definition, _save=False, idempotency_key=key)
    if tree is None:
        raise RuntimeError("Could not create scheduled run")
    for node in tree:
        validate_timeout_override(node.task.params)
        node.task.params = {"task_timeout": task_timeout, **(node.task.params or {})}
    await creator.task_repository.stage_task_tree(tree)
    return str(tree.task.id)


async def dispatch_scheduled_run(
    session: Session | AsyncSession,
    task_id: str,
    due_slot: datetime | None = None,
    *,
    expected_key: str | None = None,
    task_timeout: float = 3600,
    can_dispatch: Callable[[], bool] | None = None,
    leader_token: str | None = None,
) -> str | None:
    """Commit one run and its schedule together. Ignore stale polls and duplicate pushes."""
    from flowvane.core.execution.task_creator import TaskCreator

    creator = TaskCreator(session)
    repo = creator.task_repository
    try:
        definition = await repo.lock_schedule(task_id, due_slot)
        if definition is None:
            await repo.db.rollback()
            return None
        key = scheduled_dispatch_key(definition)
        if expected_key is not None and expected_key != key:
            await repo.db.rollback()
            return None

        # A legacy scheduler may have committed this occurrence without advancing its slot.
        duplicate = key is not None and await repo.scheduled_occurrence_exists(key)
        run_id = None
        if not duplicate:
            validate_task_timeout(task_timeout)
            try:
                run_id = await _stage_occurrence(creator, definition, key, task_timeout)
            except InvalidTaskParameters as exc:
                # Quarantine only invalid stored parameters, with normal leader fencing.
                definition.schedule_enabled = False
                definition.error = str(exc)

        if duplicate or run_id is not None:
            advanced = await repo.complete_scheduled_run(
                task_id, count_run=not duplicate, commit=False
            )
            if advanced is None:
                raise RuntimeError("Could not advance schedule")
        if leader_token is not None and not await _holds_leader_lease(repo.db, leader_token):
            await repo.db.rollback()
            return None
        if can_dispatch is not None and not can_dispatch():
            await repo.db.rollback()
            return None
        await repo.db.commit()
        if not duplicate and run_id is None:
            logger.error("Paused schedule %s due to invalid task parameters", task_id)
        return run_id
    except BaseException:
        await repo.db.rollback()
        raise


async def execute_scheduled_run(
    session: Session | AsyncSession, run_id: str, *, include_children: bool
) -> tuple[TaskModel, list[TaskModel]]:
    """Execute the committed clone and return its persisted outcome."""
    from flowvane.core.execution.task_executor import TaskExecutor
    from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository

    repository = TaskRepository(session)
    run = await repository.get_task_by_id(run_id)
    if run is None:
        raise RuntimeError("Run instance disappeared after creation")
    await TaskExecutor().execute_task_tree(
        task_tree=await repository.get_task_tree_for_api(run),
        root_task_id=run_id,
        use_streaming=False,
        db_session=session,
    )
    run = await repository.get_task_by_id(run_id)
    if run is None:
        raise RuntimeError("Run instance disappeared during execution")
    children = []
    if include_children and run.has_children:
        children = await repository.get_child_tasks_by_parent_id(run_id)
    return run, children


class InternalScheduler(BaseScheduler):
    """
    Built-in scheduler for FlowVane.

    Features:
    - Polls the database for due tasks at configurable intervals
    - Executes tasks in-process concurrently up to max_concurrent_tasks
    - Handles task completion and next_run calculation
    - Supports pause/resume without losing state
    - Multi-user support via user_id filter

    Usage:
        config = SchedulerConfig(
            poll_interval=60,          # Check every 60 seconds
            max_concurrent_tasks=5,    # Max 5 concurrent tasks
            user_id="user123"          # Optional: only process this user's tasks
        )
        scheduler = InternalScheduler(config)
        await scheduler.start()

    For CLI usage:
        flowvane scheduler --poll-interval 60 --max-concurrent 5
    """

    def __init__(
        self,
        config: Optional[SchedulerConfig] = None,
        verbose: bool = False,
        dispatch_only: bool = False,
        session_factory: Any = None,
        can_dispatch: Callable[[], bool] | None = None,
        leader_token: str | None = None,
    ):
        super().__init__(config)
        self._session_factory = session_factory
        self._can_dispatch = can_dispatch
        self._leader_token = leader_token
        # Dispatch-only (distributed) mode: each fire instantiates a pending run
        # instance and advances the definition's schedule, but does NOT execute
        # the run in-process — distributed workers lease and execute it. Used by
        # the leader node in a cluster so scheduling and execution are decoupled.
        self._dispatch_only: bool = dispatch_only
        self._poll_task: Optional[asyncio.Task[None]] = None
        # asyncio.Event/Semaphore constructors do not bind a loop on 3.10+, so
        # they are safe to create here (non-Optional); start() re-creates fresh
        # events to support restart.
        self._stop_event: asyncio.Event = asyncio.Event()
        self._pause_event: asyncio.Event = asyncio.Event()
        self._pause_event.set()  # Not paused initially
        self._active_task_ids: Set[str] = set()
        self._semaphore: asyncio.Semaphore = asyncio.Semaphore(self.config.max_concurrent_tasks)
        self._verbose: bool = verbose
        self._task_names: Dict[str, str] = {}
        self._console: Any = None
        if verbose:
            from rich.console import Console

            self._console = Console()

    def _session_context(self) -> Any:
        from flowvane.core.storage.session import session_scope
        from flowvane.core.storage import create_pooled_session

        if self._session_factory is not None:
            return session_scope(self._session_factory)
        return create_pooled_session()

    async def start(self) -> None:
        """
        Start the scheduler.

        Begins polling the database for due tasks and executing them in-process.
        Raises RuntimeError if already running.
        """
        if self.stats.state in (SchedulerState.running, SchedulerState.starting):
            raise RuntimeError("Scheduler is already running")

        logger.info(
            f"Starting internal scheduler "
            f"(poll_interval={self.config.poll_interval}s, "
            f"max_concurrent={self.config.max_concurrent_tasks})"
        )

        self.stats.state = SchedulerState.starting
        self.stats.started_at = datetime.now(timezone.utc)

        # Initialize control events
        self._stop_event = asyncio.Event()
        self._pause_event = asyncio.Event()
        self._pause_event.set()  # Not paused initially

        # Semaphore for concurrent task limiting
        self._semaphore = asyncio.Semaphore(self.config.max_concurrent_tasks)

        # Start the polling loop
        self._poll_task = asyncio.create_task(self._poll_loop())

        self.stats.state = SchedulerState.running
        logger.info("Internal scheduler started successfully")

    async def stop(self) -> None:
        """
        Stop the scheduler gracefully.

        Waits for active tasks to complete before stopping.
        """
        if self.stats.state == SchedulerState.stopped:
            logger.warning("Scheduler is already stopped")
            return

        logger.info("Stopping internal scheduler...")
        self.stats.state = SchedulerState.stopping

        # Signal the poll loop to stop
        if self._stop_event:
            self._stop_event.set()

        # Resume if paused (so the loop can check stop event)
        if self._pause_event:
            self._pause_event.set()

        # Wait for the poll task to finish
        if self._poll_task:
            try:
                await asyncio.wait_for(self._poll_task, timeout=30.0)
            except asyncio.TimeoutError:
                logger.warning("Poll task did not finish in time, cancelling")
                self._poll_task.cancel()
                try:
                    await self._poll_task
                except asyncio.CancelledError:
                    pass

        # Wait for active tasks to complete (with timeout)
        if self._active_task_ids:
            logger.info(f"Waiting for {len(self._active_task_ids)} active tasks to complete...")
            # Give active tasks some time to finish
            wait_start = datetime.now(timezone.utc)
            while self._active_task_ids:
                if (datetime.now(timezone.utc) - wait_start).total_seconds() > 60:
                    logger.warning(f"Timeout waiting for active tasks: {self._active_task_ids}")
                    break
                await asyncio.sleep(1)

        self.stats.state = SchedulerState.stopped
        logger.info("Internal scheduler stopped")

    async def pause(self) -> None:
        """
        Pause the scheduler.

        Stops polling for new tasks but allows active tasks to complete.
        """
        if self.stats.state != SchedulerState.running:
            raise RuntimeError("Can only pause a running scheduler")

        logger.info("Pausing scheduler...")
        self._pause_event.clear()
        self.stats.state = SchedulerState.paused

    async def resume(self) -> None:
        """
        Resume a paused scheduler.

        Resumes polling for due tasks.
        """
        if self.stats.state != SchedulerState.paused:
            raise RuntimeError("Can only resume a paused scheduler")

        logger.info("Resuming scheduler...")
        self._pause_event.set()
        self.stats.state = SchedulerState.running

    async def trigger(self, task_id: str) -> bool:
        """
        Manually trigger a specific task.

        Executes the task immediately regardless of schedule.

        Args:
            task_id: The task ID to trigger

        Returns:
            True if task was triggered successfully, False otherwise
        """
        logger.info(f"Manually triggering task: {task_id}")

        if task_id in self._active_task_ids:
            logger.warning(f"Task {task_id} is already executing")
            return False

        # Add to active set BEFORE creating task to prevent duplicate triggers
        self._active_task_ids.add(task_id)
        try:
            asyncio.create_task(self._execute_task(task_id))
            return True
        except Exception as e:
            # Rollback if task creation fails
            self._active_task_ids.discard(task_id)
            logger.error(f"Failed to trigger task {task_id}: {e}")
            return False

    async def get_status(self) -> SchedulerStats:
        """
        Get current scheduler status and statistics.

        Returns:
            SchedulerStats with current state and metrics
        """
        self.stats.active_tasks = len(self._active_task_ids)
        return self.stats

    def _print_task_result(
        self, task_id: str, task_name: str, status: str, error: Optional[str] = None
    ) -> None:
        """Print task execution result to console in verbose mode."""
        if not self._console:
            return
        status_colors = {
            "completed": "green",
            "failed": "red",
            "pending": "yellow",
            "in_progress": "cyan",
        }
        color = status_colors.get(status, "red")
        status_display = f"[{color}]{status}[/{color}]"
        now = datetime.now(timezone.utc).strftime("%H:%M:%S")
        line = f"  [blue][{now}][/blue]  {status_display}  {task_id}  {task_name}"
        if error and status != "completed":
            line += f"\n           [red]Error: {error}[/red]"
        self._console.print(line)

    async def _poll_loop(self) -> None:
        """
        Main polling loop that checks for due tasks.

        Runs until stop_event is set.
        """
        logger.debug("Poll loop started")

        while not self._stop_event.is_set():
            try:
                # Wait if paused
                await self._pause_event.wait()

                # Check if we should stop
                if self._stop_event.is_set():
                    break

                if self._can_dispatch is not None and not self._can_dispatch():
                    break

                # Record poll time
                self.stats.last_poll_at = datetime.now(timezone.utc)
                self.stats.next_poll_at = self.stats.last_poll_at + timedelta(
                    seconds=self.config.poll_interval
                )

                # Get due tasks
                due_tasks = await self._get_due_tasks()

                if due_tasks:
                    logger.debug(f"Found {len(due_tasks)} due tasks")
                    if self._console:
                        now = datetime.now(timezone.utc).strftime("%H:%M:%S")
                        self._console.print(
                            f"[blue][{now}][/blue] Found {len(due_tasks)} due task(s)"
                        )

                    # Execute due tasks (respecting concurrency limit).
                    # _get_due_tasks returns to_dict()'d rows, so each task is a dict.
                    for task in due_tasks:
                        if self._stop_event.is_set():
                            break

                        task_id = task.get("id", "")
                        if self._verbose:
                            task_name = task.get("name", "")
                            self._task_names[task_id] = task_name
                        if task_id not in self._active_task_ids:
                            # Add to active set BEFORE creating task to prevent
                            # duplicate scheduling during semaphore wait
                            self._active_task_ids.add(task_id)
                            try:
                                asyncio.create_task(
                                    self._execute_task(task_id, task["next_run_at"])
                                )
                            except Exception as e:
                                # Rollback if task creation fails
                                self._active_task_ids.discard(task_id)
                                logger.error(f"Failed to schedule task {task_id}: {e}")

                # Wait for next poll interval (or until stopped)
                try:
                    await asyncio.wait_for(
                        self._stop_event.wait(), timeout=self.config.poll_interval
                    )
                    # If we get here, stop_event was set
                    break
                except asyncio.TimeoutError:
                    # Normal timeout, continue polling
                    pass

            except Exception as e:
                logger.error(f"Error in poll loop: {e}", exc_info=True)
                self.stats.state = SchedulerState.error
                # Wait a bit before retrying
                await asyncio.sleep(5)
                if self.stats.state == SchedulerState.error:
                    self.stats.state = SchedulerState.running

        logger.debug("Poll loop ended")

    async def _get_due_tasks(self) -> List[Dict[str, Any]]:
        """Get tasks that are due for execution (direct database access).

        Returns:
            List of task dictionaries that are due
        """
        try:
            from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository

            async with self._session_context() as db_session:
                task_repository = TaskRepository(db_session)

                tasks = await task_repository.get_due_scheduled_tasks(
                    user_id=self.config.user_id,
                    limit=self.config.max_concurrent_tasks * 2,  # Fetch more than we can execute
                )

                return [task.to_dict() for task in tasks]

        except Exception as e:
            logger.error(f"Failed to get due tasks: {e}", exc_info=True)
            return []

    async def _execute_task(self, task_id: str, due_slot: datetime | None = None) -> None:
        """
        Execute a single scheduled task in-process against the database.

        Args:
            task_id: The task ID to execute

        Note:
            task_id must already be in _active_task_ids before calling this method.
            The caller (poll_loop or trigger) is responsible for adding it.
        """
        try:
            # Acquire semaphore to limit concurrency
            async with self._semaphore:
                self.stats.active_tasks = len(self._active_task_ids)
                if self._can_dispatch is not None and not self._can_dispatch():
                    return
                await self._execute_task_via_db(task_id, due_slot)

        finally:
            # Always remove from active tasks, even if semaphore wait was cancelled.
            # This prevents deadlock when task is added to _active_task_ids but
            # never gets to execute due to cancellation or other errors.
            self._active_task_ids.discard(task_id)
            self.stats.active_tasks = len(self._active_task_ids)

    async def _execute_task_via_db(self, task_id: str, due_slot: datetime | None = None) -> None:
        """Claim a scheduled slot, then dispatch or execute the committed clone."""
        success = False
        result = None
        error = None
        task_name = self._task_names.pop(task_id, "")
        try:
            async with self._session_context() as session:
                run_id = await dispatch_scheduled_run(
                    session,
                    task_id,
                    due_slot,
                    can_dispatch=self._can_dispatch,
                    task_timeout=self.config.task_timeout,
                    leader_token=self._leader_token,
                )
            if run_id is None:
                logger.debug("Schedule %s is stale or already dispatched", task_id)
                return

            if self._dispatch_only:
                success = True
                logger.info("Dispatched run %s for schedule %s", run_id, task_id)
            else:
                async with self._session_context() as session:
                    run, children = await execute_scheduled_run(
                        session, run_id, include_children=bool(self._console)
                    )
                    success = run.status == "completed"
                    result, error = run.result, run.error
                    for child in children:
                        self._print_task_result(
                            child.id, child.name, child.status, error=child.error
                        )
                logger.info(
                    "Scheduled task %s run %s finished (success=%s)", task_id, run_id, success
                )
        except Exception as exc:
            success = False
            error = str(exc)
            logger.error("Error firing scheduled task %s: %s", task_id, exc, exc_info=True)

        self.stats.tasks_executed += 1
        if success:
            self.stats.tasks_succeeded += 1
            status = "dispatched" if self._dispatch_only else "completed"
        else:
            self.stats.tasks_failed += 1
            status = "failed"
        self._print_task_result(task_id, task_name, status, error=error)
        self._notify_task_complete(task_id, success, result)


async def run_scheduler(
    config: Optional[SchedulerConfig] = None,
    verbose: bool = False,
    *,
    session_factory: Callable[[], Session | AsyncSession] | None = None,
) -> None:
    """
    Run the internal scheduler (blocking).

    This is a convenience function for running the scheduler as a standalone process.
    Use Ctrl+C to stop.

    Args:
        config: Optional scheduler configuration
        verbose: Show task execution results in console
        session_factory: Bind polling and execution to an existing application.

    Usage:
        import asyncio
        from flowvane.scheduler import run_scheduler, SchedulerConfig

        config = SchedulerConfig(poll_interval=30)
        asyncio.run(run_scheduler(config))
    """
    scheduler = InternalScheduler(config, verbose=verbose, session_factory=session_factory)

    # Handle shutdown signals
    import signal

    def signal_handler() -> None:
        logger.info("Received shutdown signal")
        asyncio.create_task(scheduler.stop())

    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, signal_handler)

    try:
        await scheduler.start()
        # Keep running until stopped
        while scheduler.stats.state in (SchedulerState.running, SchedulerState.paused):
            await asyncio.sleep(1)
    except Exception as e:
        logger.error(f"Scheduler error: {e}", exc_info=True)
    finally:
        if scheduler.stats.state != SchedulerState.stopped:
            await scheduler.stop()


def make_scheduler_lifespan(
    config: Optional[SchedulerConfig] = None, session_factory: Any = None
) -> Any:
    """Build a Starlette lifespan that runs the scheduler in the server process.

    This is the single-node consistency path: the poll loop shares the server's
    event loop (and SQLite single writer), so there is no second process
    contending for the database. Used by ``flowvane rest --scheduler`` and
    ``serve --all --scheduler``; clusters use ``flowvane worker`` instead.
    """
    from collections.abc import AsyncIterator
    from contextlib import asynccontextmanager

    @asynccontextmanager
    async def lifespan(_app: Any) -> AsyncIterator[None]:
        scheduler = (
            InternalScheduler(config, session_factory=session_factory)
            if session_factory
            else InternalScheduler(config)
        )
        await scheduler.start()
        try:
            yield
        finally:
            await scheduler.stop()

    return lifespan
