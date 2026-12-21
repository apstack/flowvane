import json
from pathlib import Path
from types import SimpleNamespace

import yaml
from apcore_kit.core import Registry
from click.testing import CliRunner

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def _dockerfile_cmd() -> list[str]:
    lines = (PROJECT_ROOT / "Dockerfile").read_text(encoding="utf-8").splitlines()
    cmd = next(line for line in lines if line.startswith("CMD "))
    return json.loads(cmd[len("CMD ") :])


def test_dockerfile_starts_flowvane_service() -> None:
    assert _dockerfile_cmd() == [
        "flowvane",
        "serve",
        "--host",
        "0.0.0.0",
        "--port",
        "8000",
        "--all",
        "--auth",
    ]


def test_dockerfile_command_passes_cli_startup_guards(
    monkeypatch,
) -> None:
    command = _dockerfile_cmd()
    assert command[0] == "flowvane" and command[1] == "serve"
    assert "--auth" in command  # 0.0.0.0 bind requires --auth

    from flowvane.cli import serve
    from flowvane.core.config_manager import get_config_manager

    config = get_config_manager()
    monkeypatch.setattr(config, "_data", dict(config._data))
    config.set("api.jwt_secret", "synthetic-docker-guard-jwt-secret")
    monkeypatch.setattr(
        "flowvane.app.create_app", lambda **_kwargs: SimpleNamespace(registry=Registry())
    )
    served: dict = {}
    monkeypatch.setattr(
        "flowvane.api.serve_all", lambda _registry, **options: served.update(options)
    )

    result = CliRunner().invoke(serve, command[2:])

    assert result.exit_code == 0, result.output
    assert served["host"] == "0.0.0.0"
    assert served["auth"] is True


def test_compose_maps_configurable_host_port_to_container_port_8000() -> None:
    compose = yaml.safe_load((PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))

    ports = compose["services"]["flowvane"]["ports"]

    assert ports == ["${FLOWVANE_API_PORT-${APFLOW_API_PORT:-8000}}:8000"]


def test_compose_only_exposes_runtime_environment_used_by_standalone_service() -> None:
    compose = yaml.safe_load((PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))

    service = compose["services"]["flowvane"]
    environment = service["environment"]

    assert "env_file" not in service
    assert "FLOWVANE_CLUSTER_ENABLED=${FLOWVANE_CLUSTER_ENABLED:-false}" not in environment
    assert "FLOWVANE_NODE_ROLE=${FLOWVANE_NODE_ROLE:-auto}" not in environment
    assert "FLOWVANE_NODE_ID=${FLOWVANE_NODE_ID:-}" not in environment
