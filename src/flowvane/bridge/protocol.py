"""Preserve public accounting data and redact secrets on protocol outputs."""

from collections.abc import AsyncIterator, Callable
from dataclasses import replace
from typing import Any

from apcore_kit.core import (
    Context,
    Executor,
    Registry,
    StreamCompletion,
    StreamExecution,
    redact_sensitive,
)
from apcore_kit.core.approval import ApprovalHandler
from apcore_kit.core.errors import ApprovalPendingError, ModuleError
from apcore_kit.core.pipeline import PipelineTrace
from apcore_kit.mcp import APCoreMCP

from flowvane.bridge.governance import create_governed_executor, require_network_auth
from flowvane.core.utils.credentials import redact_public_data

_USAGE_COUNTERS = frozenset(
    {
        "input",
        "output",
        "total",
        "input_tokens",
        "output_tokens",
        "total_tokens",
        "prompt_tokens",
        "completion_tokens",
    }
)
_ACCOUNTING_COUNTERS = _USAGE_COUNTERS | frozenset(
    {
        "token_budget",
        "limit_tokens",
        "spent_tokens",
        "reserved_tokens",
        "unknown_tokens",
        "remaining_tokens",
        "actual_tokens",
    }
)


def _public_error(error: ModuleError) -> ModuleError:
    """Detach transport diagnostics from raw exceptions while preserving error metadata."""
    payload = redact_public_data(ModuleError.to_dict(error))
    cause = payload.pop("cause", None)
    timestamp = payload.pop("timestamp", error.timestamp)
    public: ModuleError
    if isinstance(error, ApprovalPendingError):
        details = payload.get("details", {})
        # Kit binds its private resume credential to the exact Core decision.
        # Keep that typed decision for the transport and omit it from public diagnostics.
        public = ApprovalPendingError(
            error.result, details.get("module_id") or "", trace_id=payload.get("trace_id")
        )
        details.pop("approval_id", None)
        public.details = details
    else:
        public = ModuleError(**payload, cause=Exception(cause) if cause is not None else None)
    public.timestamp = timestamp
    return public


def _restore_accounting(source: Any, target: Any) -> Any:
    """Retain SDK name masking except for already sanitized integer accounting data."""
    if isinstance(source, dict) and isinstance(target, dict):
        for key, value in source.items():
            is_counter = key in _ACCOUNTING_COUNTERS and type(value) is int
            is_usage = (
                key in {"token_usage", "reported_usage"}
                and isinstance(value, dict)
                and set(value) <= _USAGE_COUNTERS
                and all(type(item) is int for item in value.values())
            )
            if is_counter or is_usage:
                target[key] = value.copy() if isinstance(value, dict) else value
            else:
                target[key] = _restore_accounting(value, target.get(key))
    elif isinstance(source, list) and isinstance(target, list):
        return [_restore_accounting(before, after) for before, after in zip(source, target)]
    return target


class _PublicStream:
    """Project chunks and the completion of one Core stream through the same redactor."""

    def __init__(
        self, execution: StreamExecution, redact: Callable[[dict[str, Any]], dict[str, Any]]
    ) -> None:
        self._execution = execution
        self._redact = redact

    @property
    def chunks(self) -> AsyncIterator[dict[str, Any]]:
        return self

    def __aiter__(self) -> AsyncIterator[dict[str, Any]]:
        return self

    async def __anext__(self) -> dict[str, Any]:
        try:
            return self._redact(await anext(self._execution.chunks))
        except ModuleError as error:
            raise _public_error(error) from None

    async def completion(self) -> StreamCompletion:
        result = await self._execution.completion()
        return (
            replace(result, output=self._redact(result.output))
            if result.output is not None
            else result
        )

    async def aclose(self) -> None:
        await self._execution.aclose()


class PublicExecutor:
    """Delegate policy and execution while sanitizing every result and stream chunk."""

    def __init__(self, executor: Executor) -> None:
        self._executor = executor

    @property
    def registry(self) -> Registry:
        return self._executor.registry

    def __getattr__(self, name: str) -> Any:
        return getattr(self._executor, name)

    def _redact(
        self, module_id: str, output: dict[str, Any], version_hint: str | None = None
    ) -> dict[str, Any]:
        definition = self.registry.get_definition(module_id, version_hint)
        schema = definition.output_schema if definition is not None else None
        public = redact_public_data(output, schema)
        masked = redact_sensitive(public, schema or {})
        _restore_accounting(public, masked)
        return masked

    async def call_async(
        self,
        module_id: str,
        inputs: dict[str, Any] | None = None,
        context: Context | None = None,
        version_hint: str | None = None,
    ) -> dict[str, Any]:
        try:
            result = await self._executor.call_async(module_id, inputs, context, version_hint)
        except ModuleError as error:
            raise _public_error(error) from None
        return self._redact(module_id, result, version_hint)

    async def stream(
        self,
        module_id: str,
        inputs: dict[str, Any] | None = None,
        context: Context | None = None,
        version_hint: str | None = None,
    ) -> AsyncIterator[dict[str, Any]]:
        source = self._executor.stream(module_id, inputs, context, version_hint)
        try:
            async for chunk in source:
                yield self._redact(module_id, chunk, version_hint)
        except ModuleError as error:
            raise _public_error(error) from None
        finally:
            close = getattr(source, "aclose", None)
            if close is not None:
                await close()

    def stream_with_completion(
        self,
        module_id: str,
        inputs: dict[str, Any] | None = None,
        context: Context | None = None,
        version_hint: str | None = None,
    ) -> _PublicStream:
        execution = self._executor.stream_with_completion(module_id, inputs, context, version_hint)
        return _PublicStream(
            execution, lambda output: self._redact(module_id, output, version_hint)
        )

    async def call_async_with_trace(
        self,
        module_id: str,
        inputs: dict[str, Any] | None = None,
        context: Context | None = None,
        *,
        version_hint: str | None = None,
    ) -> tuple[dict[str, Any], PipelineTrace]:
        try:
            output, trace = await self._executor.call_async_with_trace(
                module_id, inputs, context, version_hint=version_hint
            )
        except ModuleError as error:
            raise _public_error(error) from None
        return self._redact(module_id, output, version_hint), trace


class FlowVaneMCP(APCoreMCP):
    """Use flowvane's schema and credential redaction instead of token-name matching."""

    def __init__(self, backend: object, **options: Any) -> None:
        self._verified_http_identity = options.get("authenticator") is not None and options.get(
            "require_auth", True
        )
        if isinstance(backend, Registry) and options.get("governance") is None:
            handler = options.get("approval_handler")
            # Kit binds its scoped handlers to both the executor and the polling tool.
            if isinstance(handler, ApprovalHandler) and callable(
                getattr(handler, "poll_approval", None)
            ):
                handler = None
            else:
                options.pop("approval_handler", None)
            backend = create_governed_executor(
                backend,
                require_identity=self._verified_http_identity,
                approval_handler=handler,
            )
        super().__init__(backend, **{**options, "redact_output": False})
        # Wrap after SDK initialization to preserve its ACL, approval, and middleware.
        # The configured executor is exposed read-only by the current SDK.
        self._executor = PublicExecutor(self.executor)

    def serve(self, *, transport: str = "stdio", host: str = "127.0.0.1", **options: Any) -> None:
        if transport != "stdio":
            require_network_auth(host, self._verified_http_identity)
        # Start the same transport that passed validation.
        options["_use_config_transport"] = False
        super().serve(transport=transport, host=host, **options)

    def _build_server_components(self) -> tuple[Any, Any, list[Any], Any, str]:
        from flowvane.bridge.output_schema import public_output_schema

        components = super()._build_server_components()
        for tool in components[2]:
            if tool.output_schema is not None:
                # SDK handlers share these tools and read their current schema.
                tool.output_schema = public_output_schema(tool.output_schema)
        return components


ApflowMCP = FlowVaneMCP
