from flowvane._environment import get_environment
from flowvane.core.config_manager import ConfigManager


def test_environment_prefers_new_name_even_when_empty(monkeypatch):
    monkeypatch.delenv("FLOWVANE_LOG_LEVEL", raising=False)
    monkeypatch.setenv("APFLOW_LOG_LEVEL", "warning")
    assert get_environment("FLOWVANE_LOG_LEVEL") == "warning"

    monkeypatch.setenv("FLOWVANE_LOG_LEVEL", "")
    assert get_environment("FLOWVANE_LOG_LEVEL") == ""


def test_config_manager_accepts_both_environment_prefixes(monkeypatch):
    monkeypatch.delenv("FLOWVANE_API_SERVER_URL", raising=False)
    monkeypatch.setenv("APFLOW_API_SERVER_URL", "https://old.example")
    assert ConfigManager().get("api.server_url") == "https://old.example"

    monkeypatch.setenv("FLOWVANE_API_SERVER_URL", "https://new.example")
    assert ConfigManager().get("api.server_url") == "https://new.example"


def test_existing_submission_receipt_scope_survives_module_rename():
    from flowvane.core.execution.submission import submission_scope

    assert submission_scope("owner", "flowvane:task.create") == submission_scope(
        "owner", "apflow:task.create"
    )


def test_legacy_acl_rule_still_denies_renamed_module(tmp_path):
    from flowvane.bridge.access import _load_acl

    path = tmp_path / "policy.yaml"
    path.write_text(
        "default_effect: allow\nrules:\n"
        "  - callers: ['*']\n    targets: ['apflow.task.*']\n    effect: deny\n"
    )
    acl = _load_acl(str(path), path.stat().st_mtime_ns)
    assert not acl.check("external", "flowvane.task.execute")


def test_existing_sqlite_file_is_found_under_previous_home_directory(monkeypatch, tmp_path):
    from flowvane.core.storage.factory import _get_default_db_path

    monkeypatch.setattr("pathlib.Path.home", lambda: tmp_path)
    monkeypatch.setattr("flowvane.core.utils.project_detection.get_project_data_dir", lambda: None)
    database = tmp_path / ".aiperceivable" / "data" / "apflow.db"
    database.parent.mkdir(parents=True)
    database.touch()
    assert _get_default_db_path() == str(database)


def test_legacy_python_class_names_are_aliases():
    from flowvane.app import ApflowApp, FlowVaneApp
    from flowvane.bridge.protocol import ApflowMCP, FlowVaneMCP
    from flowvane.core.execution.errors import ApflowError, FlowVaneError

    assert ApflowApp is FlowVaneApp
    assert ApflowMCP is FlowVaneMCP
    assert ApflowError is FlowVaneError
