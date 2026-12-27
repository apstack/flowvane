"""Exercise flowvane modules through the installed protocol SDKs."""

import asyncio
import json
from collections.abc import AsyncIterator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, cast
from types import SimpleNamespace

import httpx
import pytest
from apcore.executor import Executor
from apcore_kit.core import Registry
from apcore_kit.core.audit import InMemoryAuditSink
from click.testing import CliRunner
from mcp import Client
from mcp.types import TextContent
from sqlalchemy.orm import Session
from sqlalchemy.engine import Engine

from flowvane.bridge.governance import create_governed_executor
from flowvane.api.combined import _serve_all_async
from flowvane.app import ApflowApp, create_app
from flowvane.bridge.module_adapter import ExecutableTaskModuleAdapter
from flowvane.bridge.protocol import FlowVaneMCP, PublicExecutor, create_authenticated_entry
from flowvane.cli import _build_cli, mcp, serve


@pytest.fixture
def sdk_app(tmp_path: Path) -> Iterator[ApflowApp]:
    app = create_app(connection_string=f"sqlite:///{tmp_path / 'sdk.db'}")
    assert isinstance(app.session, Session)
    engine = app.session.get_bind()
    assert isinstance(engine, Engine)
    try:
        yield app
    finally:
        app.session.close()
        engine.dispose()


@asynccontextmanager
async def _mcp_client(
    app: ApflowApp, executor: Executor | None = None, *, trace: bool = False
) -> AsyncIterator[Client]:
    runtime = FlowVaneMCP(
        executor or app.registry, name="flowvane-test", require_auth=False, trace=trace
    )
    server, _, _, _, _ = runtime._build_server_components()
    async with Client(server, mode="legacy") as client:
        yield client


ModuleCall = Callable[[str, dict[str, Any]], Awaitable[dict[str, Any]]]


@pytest.fixture
def strict_output_app(tmp_path: Path, reset_storage_singleton: None) -> Iterator[ApflowApp]:
    from flowvane.core.base import BaseTask
    from flowvane.core.extensions import get_registry

    class StrictOutputExecutor(BaseTask):
        id = "strict_output_probe"
        name = "Strict output probe"
        description = "Return valid sensitive values with constrained output types."
        inputs_schema = {"type": "object", "properties": {"invalid": {"type": "boolean"}}}
        outputs_schema = {
            "type": "object",
            "properties": {
                "token": {
                    "type": "object",
                    "properties": {"expires_in": {"type": "integer"}},
                    "required": ["expires_in"],
                },
                "private": {"type": "integer", "x-sensitive": True},
                "receipt": {"enum": ["private-receipt"], "x-sensitive": True},
                "token_usage": {"type": "object"},
            },
            "required": ["token", "private", "receipt", "token_usage"],
        }

        async def execute(self, inputs: dict[str, Any]) -> dict[str, Any]:
            return {
                "token": {"expires_in": "invalid" if inputs.get("invalid") else 30},
                "private": 123,
                "receipt": "private-receipt",
                "token_usage": {"total": 7},
            }

    registry = get_registry()
    registry.register(StrictOutputExecutor(), executor_class=StrictOutputExecutor)
    application = create_app(connection_string=f"sqlite:///{tmp_path / 'strict-output.db'}")
    try:
        yield application
    finally:
        application.session.close()
        application.session.get_bind().engine.dispose()
        registry.unregister(StrictOutputExecutor.id)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "protocol",
    ["native", "native-stream", "public", "public-trace", "public-stream", "rest", "rest-stream"],
)
async def test_direct_executor_validates_before_public_redaction(
    strict_output_app: ApflowApp, protocol: str
) -> None:
    from flowvane.api.rest import build_rest_app
    from starlette.testclient import TestClient

    module_id = "flowvane.strict_output_probe"
    native = create_governed_executor(strict_output_app.registry)
    public = PublicExecutor(native)
    if protocol.startswith("rest"):
        with TestClient(build_rest_app(strict_output_app.registry)) as client:
            response = client.post(
                f"/modules/{module_id}",
                json={},
                headers={"Accept": "text/event-stream"} if protocol == "rest-stream" else {},
            )
        assert response.status_code == 200, response.text
        assert "event: error" not in response.text
        output = (
            json.loads(response.text.split("data: ", 1)[1].splitlines()[0])
            if protocol == "rest-stream"
            else response.json()
        )
    elif protocol in {"native-stream", "public-stream"}:
        executor = native if protocol == "native-stream" else public
        output = [chunk async for chunk in executor.stream(module_id, {})][0]
    elif protocol == "public-trace":
        output, _trace = await public.call_async_with_trace(module_id, {})
    else:
        output = await (native if protocol == "native" else public).call_async(module_id, {})
    assert output["token_usage"] == {"total": 7}
    if protocol.startswith("native"):
        assert output["token"] == {"expires_in": 30}
        assert output["private"] == 123
        assert output["receipt"] == "private-receipt"
    else:
        assert output["token"] == output["private"] == output["receipt"] == "***REDACTED***"


@pytest.mark.asyncio
@pytest.mark.parametrize("inputs", [{"invalid": True}, {"invalid": "wrong-type"}])
async def test_direct_executor_rejects_invalid_input_and_output_before_redaction(
    strict_output_app: ApflowApp, inputs: dict[str, Any]
) -> None:
    from apcore_kit.core.errors import ModuleError

    public = PublicExecutor(create_governed_executor(strict_output_app.registry))
    with pytest.raises(ModuleError) as failure:
        await public.call_async("flowvane.strict_output_probe", inputs)
    assert failure.value.code == "SCHEMA_VALIDATION_ERROR"
    assert failure.value.details["errors"][0]["path"] == (
        "/token/expires_in" if inputs["invalid"] is True else "/invalid"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "operation", ["call", "trace", "stream", "completion", "completion-iterator"]
)
async def test_public_executor_redacts_using_the_requested_module_version(operation: str) -> None:
    from contextlib import aclosing

    from apcore_kit.core import Context, ModuleAnnotations

    class VersionedReport:
        description = "Return a report with version-specific sensitivity."
        annotations = ModuleAnnotations(streaming=True)
        input_schema = {"type": "object"}

        def __init__(self, sensitive: bool) -> None:
            self.output_schema = {
                "type": "object",
                "properties": {"receipt": {"type": "string", "x-sensitive": sensitive}},
                "required": ["receipt"],
            }
            self.calls = 0

        async def execute(self, inputs: dict[str, Any], context: Context) -> dict[str, Any]:
            self.calls += 1
            return {"receipt": "report-receipt"}

        async def stream(
            self, inputs: dict[str, Any], context: Context
        ) -> AsyncIterator[dict[str, Any]]:
            yield await self.execute(inputs, context)

    registry = Registry()
    private_report, public_report = VersionedReport(True), VersionedReport(False)
    module_id = "flowvane.versioned_report"
    registry.register(module_id, private_report, version="1.0.0")
    registry.register(module_id, public_report, version="2.0.0")
    executor = PublicExecutor(create_governed_executor(registry))
    public = {"receipt": "***REDACTED***"}

    if operation == "call":
        assert await executor.call_async(module_id, {}, version_hint="1.0.0") == public
    elif operation == "trace":
        output, _ = await executor.call_async_with_trace(module_id, {}, version_hint="1.0.0")
        assert output == public
    elif operation == "stream":
        chunks = executor.stream(module_id, {}, version_hint="1.0.0")
        assert [chunk async for chunk in chunks] == [public]
    else:
        async with aclosing(
            executor.stream_with_completion(module_id, {}, version_hint="1.0.0")
        ) as stream:
            chunks = stream if operation == "completion-iterator" else stream.chunks
            assert [chunk async for chunk in chunks] == [public]
            completion = await stream.completion()
            assert completion.output == public
            assert completion.reason == "completed"
            assert completion.output_validation.status == "passed"

    assert private_report.calls == 1 and public_report.calls == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("trace", [False, True])
async def test_mcp_sensitive_output_matches_public_schema_without_weakening_native_validation(
    strict_output_app: ApflowApp, trace: bool
) -> None:
    from copy import deepcopy
    from jsonschema import Draft202012Validator

    module_id = "flowvane.strict_output_probe"
    definition = strict_output_app.registry.get_definition(module_id)
    assert definition is not None
    original = deepcopy(definition.output_schema)
    async with _mcp_client(strict_output_app, trace=trace) as client:
        tool = next(tool for tool in (await client.list_tools()).tools if tool.name == module_id)
        result = await client.call_tool(module_id, {})
        assert not result.is_error, result.content
        assert result.structured_content == {
            "token": "***REDACTED***",
            "private": "***REDACTED***",
            "receipt": "***REDACTED***",
            "token_usage": {"total": 7},
        }
        assert tool.output_schema is not None
        Draft202012Validator(tool.output_schema).validate(result.structured_content)
        assert json.loads(cast(TextContent, result.content[0]).text) == result.structured_content
        invalid = await client.call_tool(module_id, {"invalid": True})
        assert invalid.is_error and invalid.structured_content is None
    assert definition.output_schema == original
    native = await create_governed_executor(strict_output_app.registry).call_async(module_id, {})
    assert native["token"] == {"expires_in": 30} and native["private"] == 123


@pytest.mark.asyncio
async def test_mcp_constrained_credential_text_remains_redacted_and_schema_valid(
    sdk_app: ApflowApp, monkeypatch: pytest.MonkeyPatch
) -> None:
    from apcore_kit.core import Context
    from flowvane.core.config_manager import get_config_manager

    secret = "test-key"
    monkeypatch.setenv("FLOWVANE_TEST_MCP_SCHEMA_SECRET", secret)
    configuration = get_config_manager()
    monkeypatch.setattr(configuration, "_data", dict(configuration._data))
    configuration.set(
        "security.credentials", [{"id": "test", "env_var": "FLOWVANE_TEST_MCP_SCHEMA_SECRET"}]
    )

    class ReceiptModule:
        description = "Return a constrained upstream receipt"
        input_schema = {"type": "object"}
        output_schema = {
            "type": "object",
            "properties": {
                "receipt": {"type": "string", "enum": ["prefix-" + secret], "maxLength": 15}
            },
            "required": ["receipt"],
        }

        async def execute(self, inputs: dict[str, Any], context: Context) -> dict[str, Any]:
            return {"receipt": "prefix-" + secret}

    module_id = "flowvane.constrained_receipt"
    sdk_app.registry.register(module_id, ReceiptModule())
    try:
        async with _mcp_client(sdk_app) as client:
            tool = next(
                tool for tool in (await client.list_tools()).tools if tool.name == module_id
            )
            result = await client.call_tool(module_id, {})
            assert not result.is_error, result.content
            assert result.structured_content == {"receipt": "prefix-***REDACTED***"}
            assert secret not in json.dumps(tool.output_schema)
            assert secret not in json.dumps(result.model_dump())
    finally:
        sdk_app.registry.unregister(module_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["mcp", "mcp-trace", "mcp-stream", "a2a"])
async def test_mcp_errors_redact_credentials_and_preserve_error_contract(
    sdk_app: ApflowApp,
    monkeypatch: pytest.MonkeyPatch,
    protocol: str,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from apcore_kit.core.errors import ModuleError
    from flowvane.core.config_manager import get_config_manager

    secret = "synthetic-protocol-error-credential"
    monkeypatch.setenv("FLOWVANE_TEST_PROTOCOL_SECRET", secret)
    configuration = get_config_manager()
    monkeypatch.setattr(configuration, "_data", dict(configuration._data))
    configuration.set(
        "security.credentials", [{"id": "test", "env_var": "FLOWVANE_TEST_PROTOCOL_SECRET"}]
    )
    closed: list[bool] = []

    class FailingModule:
        description = "Return a typed upstream error."
        input_schema = output_schema = {"type": "object"}

        async def execute(self, inputs: dict[str, Any], context: Any) -> dict[str, Any]:
            raise ModuleError(
                code="UPSTREAM_FAILURE",
                message=f"Upstream failed: {secret}",
                details={"diagnostic": secret, "request_id": "request-123"},
                cause=ValueError(secret),
                retryable=True,
                user_fixable=False,
                ai_guidance=f"Inspect {secret}",
                suggestion=f"Retry {secret}",
            )

        async def stream(
            self, inputs: dict[str, Any], context: Any
        ) -> AsyncIterator[dict[str, Any]]:
            try:
                yield {"progress": 1}
                await self.execute(inputs, context)
            finally:
                closed.append(True)

    sdk_app.registry.register("flowvane.failure_probe", FailingModule())
    with pytest.raises(ModuleError) as failure:
        await PublicExecutor(create_governed_executor(sdk_app.registry)).call_async(
            "flowvane.failure_probe", {}
        )
    assert failure.value.code == "UPSTREAM_FAILURE"
    assert failure.value.retryable is True and failure.value.user_fixable is False
    assert failure.value.details["request_id"] == "request-123"
    assert secret not in json.dumps(failure.value.to_dict())
    if protocol == "a2a":
        server, auth_headers = await _authorized_a2a(sdk_app.registry)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=server),
            base_url="http://test",
            headers=auth_headers,
        ) as client:
            response = await client.post(
                "/",
                headers={"A2A-Version": "1.0"},
                json={
                    "jsonrpc": "2.0",
                    "id": "failure",
                    "method": "SendMessage",
                    "params": {
                        "message": {
                            "messageId": "failure",
                            "role": "ROLE_USER",
                            "parts": [{"data": {}}],
                            "metadata": {"skillId": "flowvane.failure_probe"},
                        }
                    },
                },
            )
        assert response.status_code == 200
        assert "TASK_STATE_FAILED" in response.text
        serialized = response.text
    else:

        async def progress(progress: float, total: float | None, message: str | None) -> None:
            pass

        async with _mcp_client(sdk_app, trace=protocol == "mcp-trace") as client:
            result = await client.call_tool(
                "flowvane.failure_probe",
                {},
                progress_callback=progress if protocol == "mcp-stream" else None,
            )
        assert result.is_error
        serialized = result.model_dump_json()
        if protocol == "mcp-stream":
            assert closed == [True]
    if protocol != "a2a":
        assert "Upstream failed" in serialized
    assert secret not in serialized
    assert secret not in str([record.__dict__ for record in caplog.records])
    assert secret not in capsys.readouterr().err


@pytest.mark.asyncio
async def test_public_protocol_stream_closes_upstream_immediately() -> None:
    closed: list[bool] = []

    async def chunks(*arguments: Any) -> AsyncIterator[dict[str, Any]]:
        try:
            yield {"remaining_tokens": 10}
        finally:
            closed.append(True)

    native = SimpleNamespace(registry=Registry(), stream=chunks)
    stream = PublicExecutor(cast(Executor, native)).stream("flowvane.probe", {})
    assert await anext(stream) == {"remaining_tokens": 10}
    await getattr(stream, "aclose")()
    assert closed == [True]


async def _authorized_a2a(registry: Registry, approval_handler: Any = None):
    import jwt
    from apcore_kit.a2a import async_serve
    from apcore_kit.a2a.auth import JWTAuthenticator

    key = "fixture-key-for-flowvane-test-a2a"
    entry = create_authenticated_entry(
        registry, "test.flowvane.a2a", InMemoryAuditSink(), approval_handler
    )
    app = await async_serve(entry, auth=JWTAuthenticator(key=key, algorithms=["HS256"]))
    token = jwt.encode(
        {"sub": "flowvane-test", "roles": ["flowvane.admin"]}, key, algorithm="HS256"
    )
    return app, {"Authorization": f"Bearer {token}"}


@asynccontextmanager
async def _management_client(app: ApflowApp, protocol: str) -> AsyncIterator[ModuleCall]:
    from apcore_kit.core.approval import InMemoryApprovalHandler

    # These isolated synthetic reconciliation calls have explicit test approval.
    handler = InMemoryApprovalHandler(default_decision="approved")
    executor = create_governed_executor(
        app.registry, approval_handler=handler, audit_sink=InMemoryAuditSink()
    )
    if protocol.startswith("mcp"):
        async with _mcp_client(app, executor, trace=protocol == "mcp-trace") as client:

            async def call(action: str, inputs: dict[str, Any]) -> dict[str, Any]:
                result = await client.call_tool(f"flowvane.{action}", inputs)
                assert not result.is_error, result.content
                assert result.structured_content is not None
                return result.structured_content

            yield call
    else:
        server, auth_headers = await _authorized_a2a(app.registry, handler)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=server),
            base_url="http://test",
            headers=auth_headers,
        ) as client:

            async def call(action: str, inputs: dict[str, Any]) -> dict[str, Any]:
                request = {
                    "jsonrpc": "2.0",
                    "id": action,
                    "method": "SendMessage",
                    "params": {
                        "message": {
                            "messageId": action,
                            "role": "ROLE_USER",
                            "parts": [{"data": inputs}],
                            "metadata": {"skillId": f"flowvane.{action}"},
                        }
                    },
                }
                response = await client.post("/", json=request, headers={"A2A-Version": "1.0"})
                assert response.status_code == 200, response.text
                body = response.json()
                assert "result" in body, body
                task = body["result"].get("task", body["result"])
                assert task["status"]["state"] == "TASK_STATE_COMPLETED", body
                return task["artifacts"][0]["parts"][0]["data"]

            yield call


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["mcp", "mcp-trace", "a2a"])
async def test_protocol_redacts_secrets_and_preserves_accounting_fields(
    sdk_app: ApflowApp, protocol: str
) -> None:
    class SensitiveModule:
        description = "Verify schema and credential redaction without hiding token counters."
        input_schema = {"type": "object"}
        output_schema = {
            "type": "object",
            "$defs": {"private": {"type": "string", "x-sensitive": True}},
            "properties": {
                "private": {"$ref": "#/$defs/private"},
                "actual_tokens": {"type": ["integer", "string"], "x-sensitive": True},
            },
        }

        async def execute(self, inputs: dict[str, Any], context: Any) -> dict[str, Any]:
            return {
                "private": "private-value",
                "api_key": "credential-value",
                "resetToken": "reset-value",
                "actual_tokens": 17,
                "embedded": {"token_usage": {"resetToken": 23}},
                "token_usage": {"total": 7},
                "remaining_tokens": 93,
            }

        async def stream(
            self, inputs: dict[str, Any], context: Any
        ) -> AsyncIterator[dict[str, Any]]:
            yield await self.execute(inputs, context)

    sdk_app.registry.register("flowvane.protocol_redaction", SensitiveModule())
    async with _management_client(sdk_app, protocol) as call:
        result = await call("protocol_redaction", {})
    assert result["token_usage"] == {"total": 7}
    assert result["remaining_tokens"] == 93
    assert "private-value" not in json.dumps(result)
    assert "credential-value" not in json.dumps(result)
    assert "reset-value" not in json.dumps(result)
    assert result["actual_tokens"] != 17
    assert result["embedded"]["token_usage"] == "***REDACTED***"


@pytest.mark.asyncio
async def test_protocol_management_discovery_respects_a2a_public_approval_filter(
    sdk_app: ApflowApp,
) -> None:

    expected = {
        f"flowvane.{action}"
        for action in (
            "task.submit",
            "task.receipt",
            "task.explain",
            "run.validate",
            "run.plan",
            "run.diagnose",
            "executor.capabilities",
            "task.reconcile",
            "run.get",
            "run.retry",
            "budget.scope",
            "budget.reconcile",
            "usage.events",
            "usage.ack",
        )
    }
    async with _mcp_client(sdk_app) as client:
        assert expected <= {tool.name for tool in (await client.list_tools()).tools}
    server, auth_headers = await _authorized_a2a(sdk_app.registry)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=server), base_url="http://test", headers=auth_headers
    ) as client:
        response = await client.get("/.well-known/agent-card.json")
        assert response.status_code == 200
        public = {skill["id"] for skill in response.json().get("skills", [])}
        assert not (expected & public)
        response = await client.post(
            "/",
            headers={"A2A-Version": "1.0"},
            json={"jsonrpc": "2.0", "id": "card", "method": "GetExtendedAgentCard", "params": {}},
        )
    assert response.status_code == 200
    visible = {skill["id"] for skill in response.json()["result"]["skills"]}
    assert expected <= visible


@pytest.mark.asyncio
@pytest.mark.parametrize("streaming", [False, True])
@pytest.mark.parametrize("approval_source", ["store", "explicit_handler"])
async def test_mcp_protocol_backend_preserves_sdk_approval_configuration(
    sdk_app: ApflowApp, streaming: bool, approval_source: str
) -> None:
    from apcore_kit.core import Context, ModuleAnnotations
    from apcore_kit.mcp import InMemoryApprovalStore, StorageBackedApprovalHandler

    class ApprovalProbe:
        description = "Run the approved operation once."
        input_schema = output_schema = {
            "type": "object",
            "properties": {"count": {"type": "integer"}},
            "required": ["count"],
        }
        annotations = ModuleAnnotations(requires_approval=True, streaming=streaming)

        async def execute(self, inputs: dict[str, Any], context: Context) -> dict[str, Any]:
            calls.append(inputs["count"])
            return inputs

        async def stream(
            self, inputs: dict[str, Any], context: Context
        ) -> AsyncIterator[dict[str, Any]]:
            yield await self.execute(inputs, context)

    calls: list[int] = []
    module_id = "flowvane.approval_probe"
    sdk_app.registry.register(module_id, ApprovalProbe())
    store = InMemoryApprovalStore()
    options = (
        {"approval_store": store}
        if approval_source == "store"
        else {"approval_handler": StorageBackedApprovalHandler(store)}
    )
    runtime = FlowVaneMCP(sdk_app.registry, require_auth=False, **options)
    server, _, _, _, _ = runtime._build_server_components()
    async with Client(server, mode="legacy") as client:
        assert "__apcore_approval_check" in {
            tool.name for tool in (await client.list_tools()).tools
        }

        async def progress(progress: float, total: float | None, message: str | None) -> None:
            pass

        progress_callback = progress if streaming else None
        pending = await client.call_tool(
            module_id, {"count": 1}, progress_callback=progress_callback
        )
        assert pending.is_error and not calls
        assert pending.meta, "Pending approval must include MCP resume metadata"
        approval = pending.meta["apcore"]["approval"]
        public_id, credential = approval["approvalId"], approval["resumeToken"]
        assert public_id != credential
        assert credential not in repr(pending.content)
        status = await client.call_tool("__apcore_approval_check", {"approval_id": public_id})
        assert json.loads(cast(TextContent, status.content[0]).text)["status"] == "pending"
        assert await store.resolve(public_id, approved=True)
        result = await client.call_tool(
            module_id,
            {"count": 1},
            progress_callback=progress_callback,
            meta={"approvalId": credential},
        )
        assert not result.is_error, result.content
        assert json.loads(cast(TextContent, result.content[0]).text) == {"count": 1}
    assert calls == [1]


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["mcp", "a2a"])
async def test_protocol_budget_reconciliation_and_usage_ack_are_idempotent(
    sdk_app: ApflowApp, protocol: str
) -> None:
    from flowvane.durability.attempts import AttemptRecorder
    from flowvane.governance.ledger import BudgetLedger
    from flowvane.governance.usage import UsageRecorder

    owner = "flowvane-test" if protocol == "a2a" else None
    async with _management_client(sdk_app, protocol) as call:
        scope = await call("budget.scope", {"scope": "protocol-budget", "limit_tokens": 100})
        task = await sdk_app.task_repository.create_task(
            name="Unknown protocol receipt", user_id=owner
        )
        recorder = AttemptRecorder(sdk_app.session)
        invocation = await recorder.start(task.id, 0, 1)
        ledger = BudgetLedger(sdk_app.session)
        await ledger.reserve(scope["scope_id"], task.id, invocation, 10)
        await recorder.finish(invocation, "unknown")
        inputs = {
            "scope": "protocol-budget",
            "reservation_id": invocation,
            "actual_tokens": 5,
            "evidence_ref": "receipt:protocol-test",
        }
        first = await call("budget.reconcile", inputs)
        assert await call("budget.reconcile", inputs) == first
        page = await call("usage.events", {"after_index": 0, "limit": 10})
        assert len(page["events"]) == 1
        event = page["events"][0]
        assert event["token_usage"]["total"] == 5
        acknowledgement = await call("usage.ack", {"event_id": event["id"]})
        assert await call("usage.ack", {"event_id": event["id"]}) == acknowledgement
        stored = await UsageRecorder(sdk_app.session).list_events(owner)
        assert len(stored) == 1 and stored[0]["delivered_at"] is not None
        assert (await ledger.get_scope(scope["scope_id"])).spent_tokens == 5


@pytest.mark.asyncio
@pytest.mark.parametrize("protocol", ["mcp", "a2a"])
async def test_protocol_retry_and_submission_preserve_original_run(
    sdk_app: ApflowApp, protocol: str
) -> None:
    from flowvane.core.execution.runs import RunService

    task = await sdk_app.task_repository.create_task(
        name="Failed protocol run",
        status="failed",
        **({"user_id": "flowvane-test"} if protocol == "a2a" else {}),
    )
    await RunService(sdk_app.session).ensure_run(task.id)
    async with _management_client(sdk_app, protocol) as call:
        before = await call("run.get", {"run_id": task.id})
        request = {"run_id": task.id, "idempotency_key": "protocol-retry-1"}
        receipt = await call("run.retry", request)
        assert await call("run.retry", request) == receipt
        assert receipt["run_id"] != task.id and receipt["retry_of_run_id"] == task.id
        assert await call("run.get", {"run_id": task.id}) == before
        created = await call(
            "task.create", {"name": "Protocol draft", "idempotency_key": "protocol-create-1"}
        )
        recovered = await call("task.receipt", {"idempotency_key": "protocol-create-1"})
        assert recovered["id"] == created["id"]
        submitted = await call("task.submit", {"task_id": created["id"]})
        assert await call("task.submit", {"task_id": created["id"]}) == submitted


@pytest.mark.asyncio
async def test_mcp_task_crud_returns_valid_structured_output(sdk_app: ApflowApp) -> None:
    async with _mcp_client(sdk_app) as client:
        listed = await client.list_tools()
        create_tool = next(tool for tool in listed.tools if tool.name == "flowvane.task.create")
        assert create_tool.output_schema is not None
        assert create_tool.input_schema["required"] == ["name"]
        assert create_tool.input_schema["properties"]["priority"]["type"] == "integer"
        inputs = dict.fromkeys(create_tool.input_schema.get("required", []))
        inputs["name"] = "SDK compatibility"
        inputs["inputs"] = {"payload": {"value": None}}
        created = await client.call_tool("flowvane.task.create", inputs)
        assert not created.is_error, created.content
        assert created.structured_content is not None
        task_id = created.structured_content["id"]
        assert created.structured_content["created_at"]
        fetched = await client.call_tool("flowvane.task.get", {"task_id": task_id})
        assert not fetched.is_error, fetched.content
        assert fetched.structured_content is not None
        assert fetched.structured_content["name"] == "SDK compatibility"
        assert fetched.structured_content["inputs"] == {"payload": {"value": None}}
        list_tool = next(tool for tool in listed.tools if tool.name == "flowvane.task.list")
        tasks = await client.call_tool(
            "flowvane.task.list", dict.fromkeys(list_tool.input_schema.get("required", []))
        )
        assert not tasks.is_error, tasks.content
        assert tasks.structured_content is not None
        assert tasks.structured_content["total"] == 1


@pytest.mark.asyncio
async def test_mcp_executor_output_redacts_sensitive_local_references(sdk_app: ApflowApp) -> None:
    class SensitiveExecutor:
        async def execute(self, inputs: dict[str, Any]) -> dict[str, Any]:
            return {"value": "sdk-secret-value"}

    adapter = ExecutableTaskModuleAdapter(
        executor_class=SensitiveExecutor,
        executor_id="sensitive",
        executor_name="Sensitive output",
        executor_description="Return a sensitive value for redaction verification",
        input_schema={"type": "object"},
        output_schema={
            "type": "object",
            "$defs": {"value": {"type": "string", "x-sensitive": True}},
            "properties": {"value": {"$ref": "#/$defs/value"}},
            "required": ["value"],
        },
    )
    sdk_app.registry.register("flowvane.sensitive", adapter)
    async with _mcp_client(sdk_app) as client:
        result = await client.call_tool("flowvane.sensitive", {})
    assert not result.is_error, result.content
    assert result.structured_content is not None
    assert result.structured_content["value"] != "sdk-secret-value"
    content = result.content[0]
    assert isinstance(content, TextContent)
    assert "sdk-secret-value" not in content.text
    assert json.loads(content.text) == result.structured_content


@pytest.mark.asyncio
async def test_mcp_create_tree_accepts_omitted_optional_fields(sdk_app: ApflowApp) -> None:
    async with _mcp_client(sdk_app) as client:
        tools = (await client.list_tools()).tools
        tool = next(tool for tool in tools if tool.name == "flowvane.task.create_tree")
        fields = tool.input_schema["properties"]["tasks"]["items"]["required"]
        assert fields == ["name"]
        root = {**dict.fromkeys(fields), "name": "root"}
        child = {**dict.fromkeys(fields), "name": "child", "parent_id": "root"}
        result = await client.call_tool("flowvane.task.create_tree", {"tasks": [root, child]})
    assert not result.is_error, result.content
    assert result.structured_content is not None
    assert result.structured_content["task_count"] == 2


def _list_tasks_request() -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": "sdk-test",
        "method": "SendMessage",
        "params": {
            "message": {
                "messageId": "sdk-message",
                "role": "ROLE_USER",
                "parts": [{"data": {}}],
                "metadata": {"skillId": "flowvane.task.list"},
            }
        },
    }


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("module_id", "arguments"),
    [
        ("flowvane.task.create", {"name": "invalid", "priority": None}),
        ("flowvane.task.create_tree", {"tasks": [{"name": "invalid", "priority": None}]}),
        ("flowvane.task.list", {"status": None}),
    ],
)
async def test_mcp_wire_rejects_optional_nonnullable_values(
    sdk_app: ApflowApp, module_id: str, arguments: dict[str, Any]
) -> None:
    async with _mcp_client(sdk_app) as client:
        result = await client.call_tool(module_id, arguments)
        assert result.is_error, result.content
        tasks = await client.call_tool("flowvane.task.list", {})
    assert not tasks.is_error, tasks.content
    assert tasks.structured_content is not None
    assert tasks.structured_content["total"] == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("host", ["127.0.0.1", "0.0.0.0"])
async def test_combined_serves_governed_protocols(
    sdk_app: ApflowApp, monkeypatch: pytest.MonkeyPatch, tmp_path: Path, host: str
) -> None:
    import jwt
    from flowvane.core.config_manager import get_config_manager

    responses: dict[str, Any] = {}
    headers: dict[str, str] = {}
    audit_path = tmp_path / "governed.jsonl"
    secret = "synthetic-combined-protocol-jwt-secret"
    config = get_config_manager()
    monkeypatch.setattr(config, "_data", dict(config._data))
    config.set("api.jwt_secret", secret)
    config.set("security.audit_log_path", str(audit_path))
    token = jwt.encode({"sub": "alice"}, secret, algorithm="HS256")
    headers["Authorization"] = f"Bearer {token}"

    class InProcessServer:
        def __init__(self, config: Any) -> None:
            self.app = config.app

        async def serve(self) -> None:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=self.app), base_url="http://127.0.0.1"
            ) as client:
                denied = await client.post("/modules/flowvane.task.list", json={})
                assert denied.status_code == 401
                denied = await client.post("/a2a/", json=_list_tasks_request())
                assert denied.status_code == 401
                denied = await client.post("/mcp/", json={})
                assert denied.status_code == 401

                rest = await client.post("/modules/flowvane.task.list", json={}, headers=headers)
                assert rest.status_code == 200, rest.text
                assert rest.json() == {"tasks": [], "total": 0}

                card = await client.get("/a2a/.well-known/agent-card.json")
                responses["card"] = card.json()
                response = await client.post(
                    "/a2a/",
                    headers={**headers, "A2A-Version": "1.0"},
                    json=_list_tasks_request(),
                )
                assert response.status_code == 200, response.text
                responses["execution"] = response.json()
                await _assert_mcp_http_execution(client, headers)

    monkeypatch.setattr("uvicorn.Server", InProcessServer)
    await _serve_all_async(
        sdk_app.registry,
        host=host,
        port=9999,
        title="flowvane-test",
        version="1.0",
        description="SDK compatibility",
        cors_origins=None,
        log_level=None,
        explorer=False,
        metrics=False,
        sys_modules=False,
        push_notifications=False,
        webhook=False,
        webhook_secret=None,
        auth=True,
        scheduler=False,
    )
    records = [json.loads(line) for line in audit_path.read_text().splitlines()]
    assert [record["phase"] for record in records] == ["intent", "outcome"] * 3
    assert sdk_app.metrics.get_call_counts("flowvane.task.list") == (3, 0)
    assert all(record["identity"]["id"] == "alice" for record in records)
    assert "result" in responses["execution"], responses["execution"]
    result = responses["execution"]["result"]
    task = result.get("task", result)
    assert task["status"]["state"] == "TASK_STATE_COMPLETED", responses["execution"]
    assert task["artifacts"][0]["parts"][0]["data"] == {"tasks": [], "total": 0}


async def _assert_mcp_http_execution(
    client: httpx.AsyncClient, auth_headers: dict[str, str]
) -> None:
    version = "2025-06-18"
    headers = {
        **auth_headers,
        "Accept": "application/json, text/event-stream",
        "MCP-Protocol-Version": version,
    }
    initialized = await client.post(
        "/mcp/",
        headers=headers,
        json={
            "jsonrpc": "2.0",
            "method": "initialize",
            "id": 1,
            "params": {
                "protocolVersion": version,
                "capabilities": {},
                "clientInfo": {"name": "test", "version": "1"},
            },
        },
    )
    assert initialized.status_code == 200, initialized.text
    headers["Mcp-Session-Id"] = initialized.headers["mcp-session-id"]
    ready = await client.post(
        "/mcp/", headers=headers, json={"jsonrpc": "2.0", "method": "notifications/initialized"}
    )
    assert ready.status_code == 202, ready.text
    response = await client.post(
        "/mcp/",
        headers=headers,
        json={
            "jsonrpc": "2.0",
            "method": "tools/call",
            "id": 2,
            "params": {"name": "flowvane.task.list", "arguments": {}},
        },
    )
    assert response.status_code == 200, response.text
    payload = (
        response.json()
        if response.headers["content-type"].startswith("application/json")
        else json.loads(
            next(line[6:] for line in response.text.splitlines() if line.startswith("data: "))
        )
    )
    assert payload["result"]["structuredContent"] == {"tasks": [], "total": 0}


def test_programmatic_mcp_refuses_unauthenticated_non_loopback() -> None:
    mcp_server = FlowVaneMCP(Registry(), require_auth=False)
    with pytest.raises(ValueError, match="require --auth"):
        mcp_server.serve(transport="streamable-http", host="0.0.0.0")


@pytest.mark.parametrize("protocol", ["a2a", "mcp"])
def test_cli_protocol_servers_receive_working_executors(
    sdk_app: ApflowApp, monkeypatch: pytest.MonkeyPatch, protocol: str
) -> None:
    outputs = []

    def capture_serve(backend: Registry | Executor | PublicExecutor, **kwargs: Any) -> None:
        assert "middleware" not in kwargs
        executor = create_governed_executor(backend) if isinstance(backend, Registry) else backend
        assert executor.registry is sdk_app.registry
        outputs.append(asyncio.run(executor.call_async("flowvane.task.list", {})))

    monkeypatch.setattr("flowvane.app.create_app", lambda **_kwargs: sdk_app)
    if protocol == "a2a":
        monkeypatch.setattr("apcore_kit.a2a.serve", capture_serve)
    else:
        monkeypatch.setattr(
            "flowvane.bridge.protocol.FlowVaneMCP.serve",
            lambda self, **kwargs: capture_serve(self.executor, **kwargs),
        )
    result = CliRunner().invoke(serve if protocol == "a2a" else mcp)
    assert result.exit_code == 0, result.output
    assert outputs == [{"tasks": [], "total": 0}]


def test_generated_cli_task_commands_preserve_defaults_and_payload_nulls(
    sdk_app: ApflowApp, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from apcore_kit.cli.security.audit import AuditLogger

    monkeypatch.setattr(AuditLogger, "DEFAULT_PATH", tmp_path / "cli" / "audit.jsonl")
    monkeypatch.setattr("flowvane.app.create_app", lambda **_kwargs: sdk_app)
    command = _build_cli()
    definition = sdk_app.registry.get_definition("flowvane.task.update")
    assert definition is not None
    assert set(definition.input_schema["properties"]["result"]["type"]) == {
        "string",
        "number",
        "boolean",
        "object",
        "array",
        "null",
    }
    runner = CliRunner()
    created = runner.invoke(
        command,
        [
            "task",
            "create",
            "--name",
            "SDK CLI compatibility",
            "--input",
            "-",
            "--format",
            "json",
        ],
        input='{"inputs":{"payload":{"value":null}}}',
    )
    assert created.exit_code == 0, created.output
    task_id = json.loads(created.stdout)["id"]
    fetched = runner.invoke(command, ["task", "get", "--task-id", task_id, "--format", "json"])
    assert fetched.exit_code == 0, fetched.output
    assert json.loads(fetched.stdout)["inputs"] == {"payload": {"value": None}}
    listed = runner.invoke(command, ["task", "list", "--format", "json"])
    assert listed.exit_code == 0, listed.output
    assert json.loads(listed.stdout)["total"] == 1


def test_apcore_kit_core_shares_runtime_identity_with_apcore() -> None:
    """FlowVane imports Core via apcore_kit.core; direct apcore callers share identical types."""
    import apcore
    from apcore_kit import core as kit_core

    assert kit_core.APCore is apcore.APCore
    assert kit_core.Context is apcore.Context
    assert kit_core.Executor is apcore.Executor
    assert kit_core.Registry is apcore.Registry
    assert kit_core.ModuleError is apcore.ModuleError
    assert kit_core.ApprovalHandler is apcore.ApprovalHandler
