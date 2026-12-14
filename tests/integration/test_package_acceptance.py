"""Offline package, source-tree, and installed CLI acceptance checks."""

import ast
import json
import os
from pathlib import Path
import shutil
import site
import subprocess
import sys
import tomllib
from importlib import metadata
from typing import Any
from zipfile import ZipFile

from packaging.requirements import Requirement
from packaging.utils import canonicalize_name
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
REMOVED_DEPENDENCIES = {
    "duckdb-engine",
    "crewai",
    "litellm",
    "typer",
    "strawberry-graphql",
    "grpclib",
    "beautifulsoup4",
    "trafilatura",
}
REMOVED_EXTENSIONS = {"crewai", "llm", "generate", "grpc", "tools"}


def project_configuration() -> dict[str, Any]:
    return tomllib.loads((PROJECT_ROOT / "pyproject.toml").read_text())


def test_removed_directories_contain_no_source_artifacts() -> None:
    removed_paths = [
        *(f"src/flowvane/api/{name}" for name in ("a2a", "mcp", "graphql", "docs")),
        "src/flowvane/cli",
        *(f"src/flowvane/extensions/{name}" for name in REMOVED_EXTENSIONS),
        *(f"tests/api/{name}" for name in ("a2a", "mcp", "graphql")),
        "tests/cli/legacy",
        *(f"tests/extensions/{name}" for name in REMOVED_EXTENSIONS),
    ]
    remaining = [
        str(artifact.relative_to(PROJECT_ROOT))
        for path in removed_paths
        for artifact in (PROJECT_ROOT / path).rglob("*")
        if artifact.is_file() and "__pycache__" not in artifact.parts
    ]
    assert remaining == []


def test_declared_dependencies_exclude_removed_integrations() -> None:
    project = project_configuration()["project"]
    extras = project["optional-dependencies"]
    assert not REMOVED_EXTENSIONS.intersection(extras)
    assert not {"a2a", "cli", "graphql", "llm-key-config", "mcp", "standard"}.intersection(extras)
    requirements = [
        *project["dependencies"],
        *(value for extra in extras.values() for value in extra),
    ]
    names = {canonicalize_name(Requirement(requirement).name) for requirement in requirements}
    assert not REMOVED_DEPENDENCIES.intersection(names)
    assert "apcore-kit" in names
    assert {
        "apcore",
        "apcore-surfaces",
        "apcore-toolkit",
        "apcore-mcp",
        "apcore-a2a",
        "apcore-cli",
    }.isdisjoint(names)
    kit = next(Requirement(value) for value in requirements if value.startswith("apcore-kit["))
    # `config` and `ops` are declared directly because FlowVane imports the ACL
    # authorizer and `GovernedAuditLog` from those layers.
    assert kit.extras == {"mcp", "a2a", "cli", "config", "ops"}


def test_core_dependency_closure_excludes_removed_optional_integrations() -> None:
    pending = [
        (Requirement(value), frozenset())
        for value in project_configuration()["project"]["dependencies"]
    ]
    visited: set[tuple[str, frozenset[str]]] = set()
    while pending:
        requirement, parent_extras = pending.pop()
        if requirement.marker and not any(
            requirement.marker.evaluate({"extra": extra}) for extra in parent_extras | {""}
        ):
            continue
        name = canonicalize_name(requirement.name)
        extras = frozenset(requirement.extras)
        key = (name, extras)
        if key in visited:
            continue
        visited.add(key)
        distribution = metadata.distribution(name)
        assert requirement.specifier.contains(distribution.version, prereleases=True), requirement
        pending.extend((Requirement(value), extras) for value in distribution.requires or [])
    names = {name for name, _ in visited}
    assert "apcore" in names
    assert "greenlet" in names
    assert not REMOVED_DEPENDENCIES.intersection(names)
    assert "duckdb-engine" not in names


def test_preserved_source_has_no_removed_extension_imports() -> None:
    violations: list[str] = []
    for source in (PROJECT_ROOT / "src/flowvane").rglob("*.py"):
        for node in ast.walk(ast.parse(source.read_text())):
            if not isinstance(node, (ast.Import, ast.ImportFrom)):
                continue
            imports = []
            if isinstance(node, ast.ImportFrom):
                imports = [node.module or ""]
            elif isinstance(node, ast.Import):
                imports = [alias.name for alias in node.names]
            for imported in imports:
                if any(
                    imported == f"flowvane.extensions.{name}"
                    or imported.startswith(f"flowvane.extensions.{name}.")
                    for name in REMOVED_EXTENSIONS
                ):
                    violations.append(
                        f"{source.relative_to(PROJECT_ROOT)}:{node.lineno}: {imported}"
                    )
    assert violations == []


def test_flowvane_distribution_owns_both_commands_and_all_extras() -> None:
    project = project_configuration()["project"]
    assert project["name"] == "flowvane"
    assert project["scripts"] == {"flowvane": "flowvane.cli:main", "apflow": "flowvane.cli:main"}
    (aggregate,) = map(Requirement, project["optional-dependencies"]["all"])
    assert canonicalize_name(aggregate.name) == "flowvane"
    assert aggregate.extras == {"postgres", "scheduling", "email"}


def test_migration_history_uses_the_flowvane_distribution_version() -> None:
    from sqlalchemy import create_engine, text

    from flowvane.core.storage.migrate import MigrationHistoryTable, MigrationManager

    engine = create_engine("sqlite:///:memory:")
    migration = MigrationManager().get_all_migrations()[0]
    try:
        MigrationHistoryTable.ensure_exists(engine)
        MigrationHistoryTable.record(engine, migration)
        with engine.connect() as connection:
            recorded = connection.execute(
                text("SELECT apflow_version FROM apflow_schema_migrations")
            ).scalar_one()
    finally:
        engine.dispose()

    assert recorded == project_configuration()["project"]["version"] == metadata.version("flowvane")


def run_checked(command: list[str], directory: Path, environment: dict[str, str]) -> str:
    completed = subprocess.run(
        command,
        cwd=directory,
        env=environment,
        text=True,
        capture_output=True,
        timeout=60,
        check=False,
    )
    assert completed.returncode == 0, completed.stdout + completed.stderr
    return completed.stdout


def build_local_wheel(directory: Path, environment: dict[str, str]) -> Path:
    source = directory / "source"
    source.mkdir()
    for filename in ("pyproject.toml", "README.md", "LICENSE"):
        shutil.copy2(PROJECT_ROOT / filename, source / filename)
    shutil.copytree(
        PROJECT_ROOT / "src",
        source / "src",
        ignore=shutil.ignore_patterns("__pycache__", "*.egg-info"),
    )
    wheels = directory / "wheels"
    run_checked(
        [
            sys.executable,
            "-m",
            "build",
            "--wheel",
            "--no-isolation",
            "--outdir",
            str(wheels),
            str(source),
        ],
        directory,
        environment,
    )
    (wheel,) = wheels.glob("flowvane-*.whl")
    return wheel


def install_local_wheel(wheel: Path, directory: Path, environment: dict[str, str]) -> Path:
    installation = directory / "installed"
    run_checked(
        [sys.executable, "-m", "venv", "--system-site-packages", str(installation)],
        directory,
        environment,
    )
    destination = (
        installation
        / "lib"
        / f"python{sys.version_info.major}.{sys.version_info.minor}"
        / "site-packages"
    )
    (destination / "acceptance-dependencies.pth").write_text(
        "\n".join(site.getsitepackages()) + "\n"
    )
    run_checked(
        [
            str(installation / "bin/python"),
            "-m",
            "pip",
            "install",
            "--no-index",
            "--no-deps",
            "--ignore-installed",
            str(wheel),
        ],
        directory,
        environment,
    )
    return installation


@pytest.mark.timeout(120)
def test_offline_wheel_installs_with_current_version_and_working_console_script(
    tmp_path: Path,
) -> None:
    for build_dependency in ("build", "setuptools", "setuptools_scm", "wheel"):
        pytest.importorskip(build_dependency)
    configuration = tmp_path / "flowvane.yaml"
    connection_string = f"sqlite:///{tmp_path / 'installed.db'}"
    configuration.write_text(json.dumps({"storage": {"connection_string": connection_string}}))
    environment = {
        **os.environ,
        "PIP_NO_INDEX": "1",
        "PIP_DISABLE_PIP_VERSION_CHECK": "1",
        "FLOWVANE_CONFIG": str(configuration),
        "FLOWVANE_STORAGE_CONNECTION_STRING": connection_string,
    }
    environment.pop("PYTHONPATH", None)
    wheel = build_local_wheel(tmp_path, environment)
    with ZipFile(wheel) as archive:
        members = archive.namelist()
    assert "flowvane/py.typed" in members
    assert [name for name in members if name.startswith("flowvane/")] == ["flowvane/__init__.py"]

    installation = install_local_wheel(wheel, tmp_path, environment)
    output = run_checked(
        [
            str(installation / "bin/python"),
            "-c",
            """\
import json
import sys
from importlib.metadata import version
from importlib.util import find_spec

import flowvane
import flowvane

assert "flowvane.core" not in sys.modules
assert "flowvane.core" not in sys.modules
assert find_spec("flowvane.core") is None
assert flowvane.__all__ == flowvane.__all__
assert set(flowvane.__all__) <= set(dir(flowvane))
from flowvane import TaskManager, executor_register

assert TaskManager is flowvane.TaskManager
assert executor_register is flowvane.executor_register
assert TaskManager.__module__.startswith("flowvane.")
assert not any(name.startswith("flowvane.") for name in sys.modules)
print(json.dumps({
    "version": flowvane.__version__,
    "legacy_version": flowvane.__version__,
    "metadata": version("flowvane"),
    "file": flowvane.__file__,
    "legacy_file": flowvane.__file__,
}))
""",
        ],
        tmp_path,
        environment,
    )
    installed = json.loads(output)
    expected = project_configuration()["project"]["version"]
    assert installed["version"] == installed["legacy_version"] == installed["metadata"] == expected
    assert Path(installed["file"]).is_relative_to(installation)
    assert Path(installed["legacy_file"]).is_relative_to(installation)
    assert expected in run_checked(
        [str(installation / "bin/flowvane"), "--version"], tmp_path, environment
    )
    assert expected in run_checked(
        [str(installation / "bin/flowvane"), "--version"], tmp_path, environment
    )
    assert "FlowVane" in run_checked(
        [str(installation / "bin/flowvane"), "--help"], tmp_path, environment
    )
