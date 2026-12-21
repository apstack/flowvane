"""Network-entry governance, audit, approval, and redaction acceptance tests."""

from __future__ import annotations

import asyncio
import json
from dataclasses import asdict
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from apcore.executor import Executor
from apcore_kit.core import (
    ApprovalBinding,
    ApprovalScope,
    Context,
    Identity,
    ModuleAnnotations,
    Registry,
)
from apcore_kit.core.approval import InMemoryApprovalHandler
from apcore_kit.core.audit import AuditAck, AuditRecord
from apcore_kit.core.decorator import FunctionModule
from apcore_kit.core.errors import ModuleError
from click.testing import CliRunner
from starlette.testclient import TestClient

import flowvane.bridge.governance as governance
from flowvane.bridge.governance import (
    create_governed_executor,
    open_network_audit,
    require_network_auth,
)
from flowvane.bridge.protocol import FlowVaneMCP, PublicExecutor
from flowvane.cli import mcp, serve
from flowvane.core.config_manager import get_config_manager


@pytest.fixture
def isolated_config(monkeypatch: pytest.MonkeyPatch) -> Any:
    config = get_config_manager()
    monkeypatch.setattr(config, "_data", dict(config._data))
    return config


def _echo_registry(module_id: str = "test.echo") -> Registry:
    def echo(text: str = "ok") -> dict:
        return {"text": text}

    registry = Registry()
    registry.register(module_id, FunctionModule(echo, module_id=module_id))
    return registry


def _approval_registry(module_id: str = "flowvane.approval_probe") -> tuple[Registry, list[int]]:
    calls: list[int] = []

    def probe(count: int = 0) -> dict:
        calls.append(count)
        return {"count": count}

    registry = Registry()
    registry.register(
        module_id,
        FunctionModule(
            probe,
            module_id=module_id,
            annotations=ModuleAnnotations(requires_approval=True),
        ),
    )
    return registry, calls


def _audit_phases(path: Path) -> list[str]:
    return [json.loads(line)["phase"] for line in path.read_text().splitlines()]


# --- open_network_audit fail-closed startup (CUT-04) ---


def test_open_network_audit_default_path_records_intent_and_outcome(
    isolated_config: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    isolated_config.set("security.audit_log_path", None)
    state_dir = tmp_path / "state"
    monkeypatch.setattr(governance, "get_project_data_dir", lambda: state_dir)
    registry = _echo_registry()
    executor = create_governed_executor(registry, audit_sink=open_network_audit())

    output = asyncio.run(executor.call_async("test.echo", {"text": "hi"}))

    assert output == {"text": "hi"}
    audit_path = state_dir / "audit.jsonl"
    assert audit_path.exists()
    assert _audit_phases(audit_path) == ["intent", "outcome"]


def test_open_network_audit_refuses_unusable_destination(
    isolated_config: Any, tmp_path: Path
) -> None:
    isolated_config.set("security.audit_log_path", str(tmp_path))

    with pytest.raises(OSError):
        open_network_audit()


def test_standalone_rest_refuses_startup_when_audit_destination_unusable(
    isolated_config: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    isolated_config.set("security.audit_log_path", str(tmp_path))
    called: list[bool] = []
    monkeypatch.setattr("uvicorn.run", lambda *_args, **_kwargs: called.append(True))

    from flowvane.api.rest import serve_rest

    with pytest.raises(OSError):
        serve_rest(_echo_registry(), host="127.0.0.1", port=8080)
    assert called == []


# --- Loopback network entries still audit (CUT-04 / CUT-17) ---


def test_standalone_rest_loopback_without_auth_writes_audit(
    isolated_config: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    audit_path = tmp_path / "rest-audit.jsonl"
    isolated_config.set("security.audit_log_path", str(audit_path))
    registry = _echo_registry()
    responses: list[Any] = []

    def fake_uvicorn_run(app: Any, **_kwargs: Any) -> None:
        with TestClient(app) as client:
            responses.append(client.post("/modules/test.echo", json={"text": "hi"}))

    monkeypatch.setattr("uvicorn.run", fake_uvicorn_run)

    from flowvane.api.rest import serve_rest

    serve_rest(registry, host="127.0.0.1", port=8080, auth=False)

    assert responses[0].status_code == 200, responses[0].text
    assert responses[0].json() == {"text": "hi"}
    assert _audit_phases(audit_path) == ["intent", "outcome"]


def test_standalone_a2a_cli_loopback_without_auth_uses_audited_executor(
    isolated_config: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    audit_path = tmp_path / "a2a-audit.jsonl"
    isolated_config.set("security.audit_log_path", str(audit_path))
    registry = _echo_registry()
    captured: dict[str, Any] = {}
    monkeypatch.setattr(
        "flowvane.app.create_app", lambda **_kwargs: SimpleNamespace(registry=registry)
    )

    def capture(executor: Any, **options: Any) -> None:
        captured["executor"] = executor
        captured["options"] = options

    monkeypatch.setattr("apcore_kit.a2a.serve", capture)

    result = CliRunner().invoke(serve, [])

    assert result.exit_code == 0, result.output
    executor = captured["executor"]
    assert executor.remote_governance_ready is True
    assert asyncio.run(executor.call_async("test.echo", {"text": "hi"})) == {"text": "hi"}
    assert _audit_phases(audit_path) == ["intent", "outcome"]


@pytest.mark.parametrize("transport", ["streamable-http", "sse"])
def test_mcp_http_on_loopback_requires_auth(
    isolated_config: Any, tmp_path: Path, transport: str
) -> None:
    isolated_config.set("security.audit_log_path", str(tmp_path / "mcp.jsonl"))
    server = FlowVaneMCP(_echo_registry(), name="FlowVane", require_auth=False)

    with pytest.raises(ValueError, match="MCP HTTP requires --auth"):
        server.serve(transport=transport, host="127.0.0.1", port=8001)


def test_cli_mcp_streamable_http_loopback_without_auth_is_refused() -> None:
    result = CliRunner().invoke(
        mcp, ["--transport", "streamable-http", "--host", "127.0.0.1", "--port", "8001"]
    )

    assert result.exit_code == 1
    assert "MCP HTTP requires --auth" in result.output


@pytest.mark.parametrize("transport", ["streamable-http", "sse"])
def test_authenticated_mcp_http_validates_its_bound_entry(
    isolated_config: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, transport: str
) -> None:
    import apcore_kit.mcp.apcore_mcp as mcp_module

    class Authenticator:
        async def authenticate(self, request: Any) -> Any:
            raise AssertionError("Startup must not authenticate a request")

    isolated_config.set("security.audit_log_path", str(tmp_path / "mcp.jsonl"))
    server = FlowVaneMCP(_echo_registry(), authenticator=Authenticator(), require_auth=True)
    assert server.executor.remote_governance_ready is True
    monkeypatch.setattr(mcp_module, "asyncio", SimpleNamespace(run=lambda coro: coro.close()))
    server.serve(transport=transport, host="127.0.0.1", port=8001)


# --- stdio + --auth (warning 3) ---


def test_cli_mcp_auth_rejects_default_stdio_transport(
    isolated_config: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    isolated_config.set("api.jwt_secret", "synthetic-cli-stdio-jwt-secret")

    result = CliRunner().invoke(mcp, ["--auth"])

    assert result.exit_code != 0
    assert "HTTP MCP transport" in result.output
    assert "stdio" in result.output


@pytest.mark.asyncio
async def test_programmatic_mcp_stdio_with_auth_does_not_require_http_identity(
    isolated_config: Any, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from mcp import Client

    import apcore_kit.mcp.apcore_mcp as mcp_module
    from flowvane.api.auth import build_mcp_authenticator

    isolated_config.set("security.audit_log_path", str(tmp_path / "stdio.jsonl"))
    isolated_config.set("api.jwt_secret", "synthetic-mcp-stdio-jwt-secret")
    authenticator = build_mcp_authenticator()
    assert authenticator is not None
    registry = _echo_registry()
    server = FlowVaneMCP(registry, authenticator=authenticator, require_auth=True)

    monkeypatch.setattr(mcp_module, "asyncio", SimpleNamespace(run=lambda coro: coro.close()))
    server.serve(transport="stdio")

    built, _, _, _, _ = server._build_server_components()
    async with Client(built, mode="legacy") as client:
        tools = await client.list_tools()
        assert "test.echo" in {tool.name for tool in tools.tools}
        result = await client.call_tool("test.echo", {"text": "hi"})
        assert not result.is_error, result.content
        assert result.structured_content == {"text": "hi"}


# --- Prebuilt Executor rejection (CUT-18) ---


def test_mcp_http_rejects_prebuilt_executor_without_governed_posture() -> None:
    unaudited = Executor(_echo_registry())
    server = FlowVaneMCP(unaudited, name="FlowVane", require_auth=False)

    with pytest.raises(ValueError, match="MCP HTTP requires --auth"):
        server.serve(transport="streamable-http", host="127.0.0.1", port=8001)


def test_mcp_http_rejects_prebuilt_executor_even_with_authenticator(
    isolated_config: Any,
) -> None:
    isolated_config.set("api.jwt_secret", "synthetic-prebuilt-jwt-secret")
    from flowvane.api.auth import build_mcp_authenticator

    unaudited = Executor(_echo_registry())
    server = FlowVaneMCP(
        unaudited,
        name="FlowVane",
        authenticator=build_mcp_authenticator(),
        require_auth=True,
    )

    with pytest.raises(ValueError, match="remote-governance-ready"):
        server.serve(transport="streamable-http", host="127.0.0.1", port=8001)


# --- Observer and trace redaction (CUT-11) ---


def test_observers_and_traces_receive_only_redacted_projections(
    isolated_config: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    secret = "synthetic-observer-credential"
    monkeypatch.setenv("FLOWVANE_TEST_OBSERVER_SECRET", secret)
    isolated_config.set(
        "security.credentials", [{"id": "test", "env_var": "FLOWVANE_TEST_OBSERVER_SECRET"}]
    )

    class LeakyModule:
        description = "Return sensitive values and a configured credential"
        input_schema = {
            "type": "object",
            "properties": {
                "note": {"type": "string"},
                "private": {"type": "string", "x-sensitive": True},
            },
        }
        output_schema = {
            "type": "object",
            "properties": {
                "public": {"type": "string"},
                "private": {"type": "string", "x-sensitive": True},
            },
        }

        async def execute(self, inputs: dict[str, Any], context: Context) -> dict[str, Any]:
            return {"public": f"Bearer {secret}", "private": "private-output-value"}

    seen: list[dict[str, Any]] = []

    class CaptureObserver:
        def observe(self, outcome: dict[str, Any]) -> None:
            seen.append(outcome)

    registry = Registry()
    registry.register("leak", LeakyModule())
    executor = create_governed_executor(registry)
    executor.add_outcome_observer(CaptureObserver())

    output, trace = asyncio.run(
        PublicExecutor(executor).call_async_with_trace(
            "leak",
            {
                "note": f"prefix {secret}",
                "private": "private-input-value",
                "accessToken": "inline-token-value",
            },
            context=Context.create(),
        )
    )

    assert secret not in json.dumps(output)
    assert len(seen) == 1
    serialized_observer = json.dumps(seen[0], default=str)
    assert secret not in serialized_observer
    assert "private-input-value" not in serialized_observer
    assert "private-output-value" not in serialized_observer
    assert "inline-token-value" not in serialized_observer
    assert seen[0]["redacted_inputs"]["note"] == "***REDACTED***"
    assert seen[0]["redacted_output"]["private"] == "***REDACTED***"

    serialized_trace = json.dumps(asdict(trace), default=str)
    assert secret not in serialized_trace
    assert "private-input-value" not in serialized_trace
    assert "private-output-value" not in serialized_trace
    assert [step.name for step in trace.steps][-1] == "audit_outcome"
    assert all(step.result.action == "continue" for step in trace.steps)


# --- Approval binding and single-use consumption (CUT-02) ---


class _CapturingApprovalHandler(InMemoryApprovalHandler):
    """Pending handler whose mock out-of-band resolver approves the issued grant."""

    def __init__(self) -> None:
        super().__init__(default_decision="pending")
        self.requests: list[Any] = []
        self.verify_calls = 0
        self.consume_calls = 0

    async def request_approval(self, request: Any) -> Any:
        self.requests.append(request)
        result = await super().request_approval(request)
        assert result.status == "pending"
        credential = self.last_issued_credential
        assert credential is not None
        self.issue_grant(
            credential, request.binding, status="approved", correlation_id=result.audit_id
        )
        return result

    async def confirm_approval_audit(
        self,
        correlation_id: str,
        attempt_id: str,
        audit_id: str,
        receipt: str | None,
    ) -> Any:
        from apcore.approval_scope import AuditGateConfirmResult

        return AuditGateConfirmResult(confirmed=True, gate_state="confirmed", reason=None)

    async def verify_approval(self, credential: str, binding: ApprovalBinding, now_ms: int) -> Any:
        self.verify_calls += 1
        return await super().verify_approval(credential, binding, now_ms)

    async def consume_approval(self, credential: str, binding: ApprovalBinding, now_ms: int) -> Any:
        self.consume_calls += 1
        return await super().consume_approval(credential, binding, now_ms)


def _identity_context() -> Context:
    return Context.create(identity=Identity(id="alice"))


@pytest.mark.parametrize("streaming", [False, True])
def test_authenticated_rest_binds_approvals_to_the_rest_entry(
    isolated_config: Any, tmp_path: Path, streaming: bool
) -> None:
    import jwt

    from flowvane.api.auth import apply_rest_auth, build_mcp_authenticator
    from flowvane.api.rest import build_rest_app

    module_id = "flowvane.approval_probe"
    registry, calls = _approval_registry(module_id)
    handler = _CapturingApprovalHandler()
    key = "fixture-key-for-flowvane-rest-entry"
    isolated_config.set("api.jwt_secret", key)
    isolated_config.set("security.audit_log_path", str(tmp_path / "rest-audit.jsonl"))
    authenticator = build_mcp_authenticator()
    assert authenticator is not None
    app = build_rest_app(registry, require_identity=True, approval_handler=handler)
    path = f"/modules/{module_id}"
    token = jwt.encode({"sub": "alice"}, key, algorithm="HS256")
    headers = {"Authorization": f"Bearer {token}"}
    if streaming:
        headers["Accept"] = "text/event-stream"

    with TestClient(apply_rest_auth(app, authenticator)) as client:
        assert client.post(path, json={"count": 1}).status_code == 401
        response = client.post(path, json={"count": 1}, headers=headers)

    if streaming:
        assert response.status_code == 200
        assert "event: error" in response.text and "APPROVAL_PENDING" in response.text
    else:
        assert response.status_code == 202
        assert response.json()["error"]["code"] == "APPROVAL_PENDING"
    assert calls == []
    (request,) = handler.requests
    assert request.context.identity.id == "alice"
    assert request.binding.scope.entry_id == "flowvane.rest"


@pytest.mark.asyncio
async def test_approval_binding_snapshot_scope_and_single_use() -> None:
    module_id = "flowvane.approval_probe"
    registry, calls = _approval_registry(module_id)
    handler = _CapturingApprovalHandler()
    executor = create_governed_executor(registry, approval_handler=handler)

    with pytest.raises(ModuleError) as pending:
        await executor.call_async(module_id, {"count": 1}, context=_identity_context())
    assert pending.value.code == "APPROVAL_PENDING"
    credential = handler.last_issued_credential
    assert credential is not None
    binding = handler.requests[0].binding
    assert isinstance(binding, ApprovalBinding)
    assert binding.registry_namespace == registry.registry_namespace
    assert binding.resolved_module_id == module_id
    assert binding.module_version
    assert binding.version_slot
    assert isinstance(binding.registration_generation, int)
    assert binding.caller_id == handler.requests[0].context.caller_id
    assert binding.identity_projection and "alice" in binding.identity_projection
    assert binding.canonical_args_digest
    assert binding.digest_encoding_version == "apcore-canon-v1"
    assert binding.binding_format_version == "apcore-approval-v2"
    assert isinstance(binding.scope, ApprovalScope)
    assert binding.scope.entry_id and binding.scope.partition_id
    assert binding.scope.approval_requirement_digest
    assert isinstance(binding.scope.revocation_epoch, int)
    assert "alice" in binding.scope.authority_scope.delegation_chain

    # Step 7 verify is read-only: a mismatched resume is denied without consuming.
    with pytest.raises(ModuleError) as mismatch:
        await executor.call_async(
            module_id,
            {"count": 2, "_approval_token": credential},
            context=_identity_context(),
        )
    assert mismatch.value.code == "APPROVAL_DENIED"
    assert handler.verify_calls == 1 and handler.consume_calls == 0
    assert not handler.is_consumed(credential)

    # Matching resume consumes once and dispatches once.
    assert await executor.call_async(
        module_id, {"count": 1, "_approval_token": credential}, context=_identity_context()
    ) == {"count": 1}
    assert handler.verify_calls == 2 and handler.consume_calls == 1
    assert handler.is_consumed(credential)
    assert calls == [1]

    # Replaying the consumed credential is denied before consume.
    with pytest.raises(ModuleError) as replay:
        await executor.call_async(
            module_id, {"count": 1, "_approval_token": credential}, context=_identity_context()
        )
    assert replay.value.code == "APPROVAL_DENIED"
    assert handler.consume_calls == 1
    assert calls == [1]


@pytest.mark.asyncio
async def test_approval_concurrent_resumes_dispatch_at_most_once() -> None:
    module_id = "flowvane.approval_probe"
    registry, calls = _approval_registry(module_id)
    handler = _CapturingApprovalHandler()
    executor = create_governed_executor(registry, approval_handler=handler)

    with pytest.raises(ModuleError):
        await executor.call_async(module_id, {"count": 7}, context=_identity_context())
    credential = handler.last_issued_credential
    assert credential is not None

    results = await asyncio.gather(
        *[
            executor.call_async(
                module_id,
                {"count": 7, "_approval_token": credential},
                context=_identity_context(),
            )
            for _ in range(2)
        ],
        return_exceptions=True,
    )

    successes = [item for item in results if isinstance(item, dict)]
    failures = [item for item in results if isinstance(item, ModuleError)]
    assert successes == [{"count": 7}]
    assert len(failures) == 1 and failures[0].code == "APPROVAL_DENIED"
    assert calls == [7]


@pytest.mark.asyncio
async def test_expired_approval_credential_is_denied_without_dispatch() -> None:
    module_id = "flowvane.approval_probe"
    registry, calls = _approval_registry(module_id)
    handler = _CapturingApprovalHandler()
    executor = create_governed_executor(registry, approval_handler=handler)

    with pytest.raises(ModuleError):
        await executor.call_async(module_id, {"count": 9}, context=_identity_context())
    binding = handler.requests[0].binding
    handler.issue_grant("expired-approval-credential", binding, status="approved", expires_at_ms=0)

    with pytest.raises(ModuleError) as expired:
        await executor.call_async(
            module_id,
            {"count": 9, "_approval_token": "expired-approval-credential"},
            context=_identity_context(),
        )

    assert expired.value.code == "APPROVAL_DENIED"
    assert not handler.is_consumed("expired-approval-credential")
    assert calls == []


# --- Pre-dispatch audit reservation failure (CUT-05) ---


class _ToggleAuditSink:
    def __init__(self) -> None:
        self.fail = False
        self.entries: list[AuditRecord] = []

    async def record(self, entry: AuditRecord) -> AuditAck:
        self.entries.append(entry)
        if self.fail:
            return AuditAck(acknowledged=False)
        return AuditAck(acknowledged=True, record_id=entry.audit_id)


@pytest.mark.asyncio
async def test_reservation_failure_aborts_before_dispatch_and_preserves_approval_grant() -> None:
    module_id = "flowvane.approval_probe"
    registry, calls = _approval_registry(module_id)
    handler = _CapturingApprovalHandler()
    audit = _ToggleAuditSink()
    executor = create_governed_executor(registry, approval_handler=handler, audit_sink=audit)

    with pytest.raises(ModuleError) as pending:
        await executor.call_async(module_id, {"count": 1}, context=_identity_context())
    assert pending.value.code == "APPROVAL_PENDING"
    credential = handler.last_issued_credential
    assert credential is not None
    handle = registry.current_generation_handle(module_id)

    audit.fail = True
    with pytest.raises(ModuleError) as denied:
        await executor.call_async(
            module_id,
            {"count": 1, "_approval_token": credential},
            context=_identity_context(),
        )

    assert denied.value.code == "AUDIT_RESERVATION_FAILED"
    details = denied.value.details
    assert details["execution_state"] == "not_executed"
    assert details["executed"] is False
    assert details["audit_status"] == "reservation_failed"
    assert details["retryable"] is False
    assert details["audit_id"] and details["attempt_id"] and details["trace_id"]
    assert details["module_outcome"] == "unknown"
    assert calls == []
    assert registry.active_leases(handle) == 0
    assert not handler.is_consumed(credential)
    assert handler.consume_calls == 0

    # The unconsumed grant remains usable after the sink recovers.
    audit.fail = False
    assert await executor.call_async(
        module_id, {"count": 1, "_approval_token": credential}, context=_identity_context()
    ) == {"count": 1}
    assert calls == [1]
    assert handler.is_consumed(credential)


def test_rest_maps_reservation_failure_to_503_with_recovery_details() -> None:
    module_id = "flowvane.approval_probe"
    registry, calls = _approval_registry(module_id)
    handler = _CapturingApprovalHandler()
    audit = _ToggleAuditSink()

    from flowvane.api.rest import build_rest_app

    app = build_rest_app(registry, approval_handler=handler, audit_sink=audit)
    client = TestClient(app)
    first = client.post(f"/modules/{module_id}", json={"count": 1})
    assert first.status_code == 202, first.text
    credential = handler.last_issued_credential
    assert credential is not None

    audit.fail = True
    response = client.post(
        f"/modules/{module_id}", json={"count": 1, "_approval_token": credential}
    )

    assert response.status_code == 503
    error = response.json()["error"]
    assert error["code"] == "AUDIT_RESERVATION_FAILED"
    assert error["details"]["execution_state"] == "not_executed"
    assert error["details"]["executed"] is False
    assert error["details"]["audit_status"] == "reservation_failed"
    assert error["retryable"] is False
    assert calls == []


def test_governed_executor_audits_by_default_and_allows_explicit_local_opt_out(
    isolated_config: Any, tmp_path: Path
) -> None:
    audit_path = tmp_path / "default-audit.jsonl"
    isolated_config.set("security.audit_log_path", str(audit_path))
    registry = _echo_registry()

    executor = create_governed_executor(registry, require_identity=False)
    assert executor.remote_governance_ready is True
    asyncio.run(executor.call_async("test.echo", {"text": "hi"}))
    assert _audit_phases(audit_path) == ["intent", "outcome"]

    isolated_config.set("security.audit_log_path", str(tmp_path))
    local = create_governed_executor(_echo_registry(), audit_disabled=True)
    assert local._governed_config.audit_disabled is True
    assert asyncio.run(local.call_async("test.echo", {"text": "hi"})) == {"text": "hi"}

    with pytest.raises(ValueError, match="conflicts"):
        create_governed_executor(
            _echo_registry(), audit_sink=_ToggleAuditSink(), audit_disabled=True
        )


def test_require_network_auth_still_rejects_loopback_and_non_loopback_correctly() -> None:
    with pytest.raises(ValueError, match="require --auth"):
        require_network_auth("0.0.0.0", False)
    require_network_auth("127.0.0.1", False)
    require_network_auth("::1", False)
    require_network_auth("0.0.0.0", True)
