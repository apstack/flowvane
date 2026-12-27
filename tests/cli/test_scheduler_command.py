"""CLI scheduling reuses the application's selected engine and execution services."""

from __future__ import annotations

from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest
from click.testing import CliRunner

from flowvane.cli import scheduler
from flowvane.scheduler.internal import InternalScheduler


def test_scheduler_maps_options_to_config(monkeypatch: pytest.MonkeyPatch) -> None:
    app = MagicMock()
    run = AsyncMock()
    monkeypatch.setattr("flowvane.app.create_app", lambda **kwargs: app)
    monkeypatch.setattr("flowvane.scheduler.internal.run_scheduler", run)
    result = CliRunner().invoke(
        scheduler,
        ["--poll-interval", "5", "--max-concurrent", "3", "--user-id", "u1", "--verbose"],
    )
    assert result.exit_code == 0, result.output
    run.assert_awaited_once()
    assert run.await_args is not None
    config = run.await_args.args[0]
    assert config.poll_interval == 5
    assert config.max_concurrent_tasks == 3
    assert config.user_id == "u1"
    assert run.await_args.kwargs["verbose"] is True
    assert run.await_args.kwargs["session_factory"] is app.session_factory


@pytest.mark.parametrize("explicit", [True, False])
def test_scheduler_binds_app_database_without_touching_global_pool(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, explicit: bool
) -> None:
    configured = tmp_path / "configured.db"
    chosen = tmp_path / "chosen.db"
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{configured}")
    observed = []
    pool = MagicMock(side_effect=AssertionError("Unexpected global pool access"))
    monkeypatch.setattr("flowvane.core.storage.factory.get_session_pool_manager", pool)

    async def inspect_session(self: InternalScheduler) -> None:
        async with self._session_context() as session:
            observed.append(
                (Path(session.get_bind().url.database), "flowvane_execution" in session.info)
            )

    monkeypatch.setattr(InternalScheduler, "start", inspect_session)
    args = ["--db", f"sqlite:///{chosen}"] if explicit else []
    result = CliRunner().invoke(scheduler, args)
    assert result.exit_code == 0, result.output
    pool.assert_not_called()
    assert observed == [(chosen if explicit else configured, True)]
    assert chosen.exists() is explicit
    assert configured.exists() is not explicit


def test_scheduler_log_level_calls_setup_logging(monkeypatch: pytest.MonkeyPatch) -> None:
    setup = MagicMock()
    monkeypatch.setattr("flowvane.app.create_app", MagicMock())
    monkeypatch.setattr("flowvane.scheduler.internal.run_scheduler", AsyncMock())
    monkeypatch.setattr("flowvane.logger.setup_logging", setup)
    result = CliRunner().invoke(scheduler, ["--log-level", "DEBUG"])
    assert result.exit_code == 0, result.output
    setup.assert_called_once_with("DEBUG")
