"""Host policy and durable audit for the governed Core executor."""

from __future__ import annotations

import ipaddress
from pathlib import Path
from typing import Any

from apcore_kit.config import ACLAuthorizer
from apcore_kit.core import Context, Executor, Registry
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


def create_governed_executor(
    registry: Registry,
    *,
    require_identity: bool = False,
    approval_handler: ApprovalHandler | None = None,
    audit_sink: AuditSink | None = None,
) -> Executor:
    """Assemble the common governed executor for FlowVane's protocol surfaces."""
    if approval_handler is not None and not isinstance(approval_handler, ApprovalHandler):
        raise TypeError("FlowVane approval requires an ApprovalHandler")
    audit_disabled = False
    if audit_sink is None:
        if require_identity:
            audit_sink = open_network_audit()
        else:
            audit_disabled = True
    return Executor(
        registry,
        authorizer=_FlowVaneAuthorizer(require_identity),
        audit_sink=audit_sink,
        audit_disabled=audit_disabled,
        approval_handler=approval_handler,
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
