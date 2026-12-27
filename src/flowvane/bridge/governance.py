"""Host policy and durable audit for the governed Core executor."""

from __future__ import annotations

import ipaddress
import json
import os
import re
from pathlib import Path
from typing import Any

from apcore.entry import EntryScope
from apcore.executor import Executor
from apcore.executor_settings import ExecutorSettings
from apcore.utils.redaction import AuditRedactionSettings
from apcore_kit.config import ACLAuthorizer
from apcore_kit.core import Context, Registry
from apcore_kit.core.approval import ApprovalHandler
from apcore_kit.core.audit import AuditSink
from apcore_kit.core.authorizer import AccessDecision, AuthorizationRequest, VisibilityDecision
from apcore_kit.core.errors import ModuleError
from apcore_kit.core.registry.types import ModuleDescriptor
from apcore_kit.ops import GovernedAuditLog

from flowvane.bridge.access import check_capability_context, load_capability_acl
from flowvane.core.config_manager import get_config_manager
from flowvane.core.utils.project_detection import get_project_data_dir


class _FlowVaneAuthorizer:
    """Apply the deployment's capability policy during admission and discovery."""

    def __init__(self, require_identity: bool) -> None:
        self._require_identity = require_identity

    def set_require_identity(self, require_identity: bool) -> None:
        """Select the identity requirement once the transport is known."""
        self._require_identity = require_identity

    def _check_context(self, module_id: str, context: Context[Any]) -> None:
        if self._require_identity and context.identity is None:
            raise ModuleError(code="ACL_DENIED", message="A verified identity is required")
        check_capability_context(module_id, context)

    async def authorize(self, request: AuthorizationRequest) -> AccessDecision:
        try:
            self._check_context(request.module_id, request.context)
            acl = load_capability_acl()
            if acl is not None:
                return await ACLAuthorizer(acl).authorize(request)
        except ModuleError as error:
            return AccessDecision("deny", reason=error.message)
        return AccessDecision("allow")

    def check_visibility(
        self, module_id: str, descriptor: ModuleDescriptor, context: Context[Any]
    ) -> VisibilityDecision:
        try:
            self._check_context(module_id, context)
            acl = load_capability_acl()
            if acl is not None:
                return ACLAuthorizer(acl).check_visibility(module_id, descriptor, context)
        except ModuleError as error:
            return VisibilityDecision(False, "denied", error.message)
        return VisibilityDecision(True, "allowed")


def require_network_auth(host: str, auth: bool) -> None:
    """Unauthenticated service launch is limited to an explicit loopback bind."""
    if auth or host.lower() == "localhost":
        return
    try:
        if ipaddress.ip_address(host).is_loopback:
            return
    except ValueError:
        pass
    raise ValueError("Non-loopback FlowVane servers require --auth")


def _flowvane_audit_redaction() -> AuditRedactionSettings:
    """Compile FlowVane credential rules for Core's pre-observer/watch redaction."""
    configured = get_config_manager().get("security.credentials", [])
    patterns = [
        r"\b(?:Bearer|Basic)\s+[A-Za-z0-9._~+/=-]+",
        r"https?://[^/@\s]+@",
        r"[?&](?:api[_-]?key|token|access_token|password)=[^&#\s]*",
    ]
    if isinstance(configured, list):
        for entry in configured:
            if not isinstance(entry, dict):
                continue
            secret = os.environ.get(str(entry.get("env_var", "")), "")
            if not secret:
                continue
            variants = {
                secret,
                repr(secret)[1:-1],
                ascii(secret)[1:-1],
                json.dumps(secret)[1:-1],
                json.dumps(secret, ensure_ascii=False)[1:-1],
            }
            patterns.extend(re.escape(variant) for variant in variants if variant)
    compiled = tuple(
        re.compile(pattern, flags=re.IGNORECASE) for pattern in dict.fromkeys(patterns)
    )
    defaults = AuditRedactionSettings()
    extra_keys = (
        "proxyauthorization",
        "smtppassword",
        "authtoken",
        "accesstoken",
        "refreshtoken",
        "clientsecret",
        "setcookie",
    )
    return AuditRedactionSettings(
        sensitive_keys=tuple(dict.fromkeys((*defaults.sensitive_keys, *extra_keys))),
        compiled_regex_patterns=compiled,
        replacement=defaults.replacement,
        max_regex_scan_length=defaults.max_regex_scan_length,
    )


def _flowvane_executor_settings() -> ExecutorSettings:
    return ExecutorSettings(audit_redaction=_flowvane_audit_redaction())


def outcome_observers(registry: Registry) -> list[Any]:
    """Use the same application collectors for local and authenticated entries."""
    from apcore.perception import ErrorHistoryObserver
    from apcore_kit.ops import MetricsObserver

    observers: list[Any] = []
    if (metrics := getattr(registry, "flowvane_metrics", None)) is not None:
        observers.append(MetricsObserver(metrics))
    if (history := getattr(registry, "flowvane_error_history", None)) is not None:
        observers.append(ErrorHistoryObserver(history))
    return observers


def create_governed_executor(
    registry: Registry,
    *,
    require_identity: bool = False,
    approval_handler: ApprovalHandler | None = None,
    audit_sink: AuditSink | None = None,
    audit_disabled: bool = False,
    authorizer: _FlowVaneAuthorizer | None = None,
    entry_scope: EntryScope | None = None,
) -> Executor:
    """Assemble the common governed executor for FlowVane's protocol surfaces.

    The executor audits by default: when no ``audit_sink`` is supplied it opens
    the persistent network audit sink, regardless of ``require_identity`` or a
    loopback bind. Only a genuinely single-principal local assembly may pass
    ``audit_disabled=True`` explicitly; a bad sink still refuses startup.
    """
    if audit_disabled and audit_sink is not None:
        raise ValueError("audit_disabled conflicts with an explicit audit_sink")
    if approval_handler is not None and not isinstance(approval_handler, ApprovalHandler):
        raise TypeError("FlowVane approval requires an ApprovalHandler")
    if audit_sink is None and not audit_disabled:
        audit_sink = open_network_audit()
    return Executor(
        registry,
        authorizer=authorizer or _FlowVaneAuthorizer(require_identity),
        audit_sink=audit_sink,
        audit_disabled=audit_disabled,
        approval_handler=approval_handler,
        settings_provider=_flowvane_executor_settings,
        outcome_observers=outcome_observers(registry),
        entry_scope=entry_scope,
    )


def open_network_audit() -> AuditSink:
    """Open the persistent audit sink a network-facing surface must have.

    Network identity and audit enablement are separate decisions: a surface is
    audited because it can be reached by more than one principal, not because a
    bearer token happens to be configured. Callers that bind an explicit entry
    pass the same sink they already opened; this helper is the default for
    surfaces that have not.
    """
    configured_path = get_config_manager().get("security.audit_log_path")
    state_dir = get_project_data_dir() or Path.home() / ".local" / "state" / "flowvane"
    audit_path = (
        Path(configured_path).expanduser() if configured_path else state_dir / "audit.jsonl"
    )
    audit_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    return GovernedAuditLog.open(audit_path)
