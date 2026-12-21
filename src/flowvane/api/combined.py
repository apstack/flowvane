"""
Unified REST + A2A + MCP server for FlowVane.

Mounts the registry-driven REST app (flowvane.api.rest), the apcore-a2a ASGI app,
and the apcore-mcp ASGI app under a single Starlette application served by one
uvicorn process:

    /        -> REST/JSON + OpenAPI docs   (flowvane.api.rest)
    /a2a     -> A2A agent                  (apcore-a2a)
    /mcp     -> MCP streamable-http server (apcore-mcp)

Follows the embedding pattern documented by ``apcore_kit.mcp.async_serve``: the MCP
app is an async context manager whose transport session manager must stay alive
for the lifetime of the server, so uvicorn runs *inside* the ``async with`` block.
"""

from __future__ import annotations

import asyncio
from typing import Any, Optional

from apcore_kit.core import Registry
from apcore_kit.core.approval import ApprovalHandler
from apcore_kit.core.audit import AuditSink
from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.routing import Mount

from flowvane.api.rest import build_rest_app
from flowvane.bridge.governance import (
    open_network_audit,
    require_network_auth,
)
from flowvane.logger import get_logger

logger = get_logger(__name__)


def assemble_combined(
    rest_app: Starlette,
    a2a_app: Starlette,
    mcp_app: Starlette,
    *,
    cors_origins: Optional[list[str]] = None,
) -> Starlette:
    """Mount A2A, REST, and MCP under one Starlette with clean top-level paths.

    apcore-mcp hardcodes its streamable-http endpoint at ``/mcp`` inside the MCP
    app (alongside ``/health`` and ``/metrics``), so mounting that app under a
    ``/mcp`` prefix would bury the endpoint at ``/mcp/mcp``. Instead the MCP app
    is mounted at the root as a catch-all and the lightweight REST routes are
    lifted ahead of it, so the surface is::

        /, /docs, /openapi.json, /modules*  -> REST   (lifted routes)
        /a2a/*                              -> A2A     (mounted, middleware kept)
        /mcp, /health, /metrics             -> MCP     (root mount, middleware kept)

    A2A and MCP keep their own middleware via mounting; REST carries none of note
    (optional CORS is applied here at the parent instead).
    """
    routes = [
        Mount("/a2a", app=a2a_app),
        *rest_app.routes,
        Mount("/", app=mcp_app),
    ]
    middleware: list[Middleware] = []
    if cors_origins:
        from starlette.middleware.cors import CORSMiddleware

        middleware.append(
            Middleware(
                CORSMiddleware,
                allow_origins=cors_origins,
                allow_methods=["*"],
                allow_headers=["*"],
            )
        )
    return Starlette(routes=routes, middleware=middleware)


async def _serve_all_async(
    registry: Registry,
    *,
    host: str,
    port: int,
    title: str,
    version: str,
    description: str,
    cors_origins: Optional[list[str]],
    log_level: Optional[str],
    explorer: bool,
    metrics: bool,
    sys_modules: bool,
    push_notifications: bool,
    webhook: bool,
    webhook_secret: Optional[str],
    auth: bool,
    scheduler: bool,
    approval_handler: ApprovalHandler | None = None,
    audit_sink: AuditSink | None = None,
) -> None:
    """Assemble the combined app and run uvicorn inside the MCP async context.

    When ``auth`` is set, every face validates the same JWT: A2A and MCP each
    carry their own authenticator (so their sub-apps self-authenticate, keeping
    A2A agent-card discovery exempt), while a parent AuthMiddleware guards the
    REST module routes. The parent exempts the /a2a and /mcp prefixes (handled
    by the sub-apps), the HMAC webhook, and the public REST metadata paths.
    Raises RuntimeError if auth is requested without ``api.jwt_secret`` set.
    """
    import uvicorn
    from apcore_kit.a2a import async_serve as a2a_async_serve
    from flowvane.bridge.protocol import FlowVaneMCP, create_authenticated_entry

    require_network_auth(host, auth)
    if not auth:
        raise ValueError("Unified A2A and MCP serving requires --auth")
    base_url = f"http://{host}:{port}"
    # The webhook route is lifted to the top level alongside the other REST routes
    # by assemble_combined (*rest_app.routes), so it serves at /webhook/trigger/...
    extra_routes = None
    if webhook:
        from flowvane.api.webhook import build_webhook_routes

        factory = getattr(registry, "apflow_session_factory", None)
        extra_routes = (
            build_webhook_routes(secret_key=webhook_secret, session_factory=factory)
            if factory
            else build_webhook_routes(secret_key=webhook_secret)
        )

    a2a_auth = None
    mcp_auth = None
    if auth:
        from flowvane.api.auth import build_a2a_authenticator, build_mcp_authenticator

        a2a_auth = build_a2a_authenticator()
        mcp_auth = build_mcp_authenticator()
        if a2a_auth is None or mcp_auth is None:
            # Both builders return None when api.jwt_secret is not configured.
            # Pressing on here would silently leave A2A/MCP unauthenticated
            # (auth=None/require_auth with no authenticator) and wrap REST in
            # an AuthMiddleware backed by a None authenticator, crashing every
            # request with a 500 — fail loudly instead, matching serve_rest.
            raise RuntimeError("auth requested but api.jwt_secret is not configured")

    # Every network entry the combined app exposes writes to the same
    # fail-closed audit sink. Opening it here also means a misconfigured audit
    # path refuses startup instead of silently serving unaudited calls.
    if audit_sink is None:
        audit_sink = open_network_audit()

    # CORS is applied once at the combined parent (assemble_combined), so the REST
    # sub-app is built without its own CORS layer here.
    rest_app = build_rest_app(
        registry,
        title=title,
        version=version,
        extra_routes=extra_routes,
        approval_handler=approval_handler,
        audit_sink=audit_sink,
        require_identity=auth,
    )

    a2a_entry = create_authenticated_entry(registry, "flowvane.a2a", audit_sink, approval_handler)
    a2a_app = await a2a_async_serve(
        a2a_entry,
        name=title,
        version=version,
        description=description,
        url=f"{base_url}/a2a",
        explorer=explorer,
        metrics=metrics,
        sys_modules=sys_modules,
        cors_origins=cors_origins,
        push_notifications=push_notifications,
        auth=a2a_auth,
    )

    # The MCP transport session manager lives for the duration of this block, so
    # uvicorn must run inside it (per apcore_kit.mcp.async_serve's documented pattern).
    mcp_entry = create_authenticated_entry(
        registry, "flowvane.mcp", audit_sink, approval_handler, project_outputs=False
    )
    mcp_server = FlowVaneMCP(
        mcp_entry,
        name=title,
        version=version,
        observability=metrics,
        authenticator=mcp_auth,
        require_auth=auth,
    )
    async with mcp_server.async_serve(explorer=explorer, allow_execute=explorer) as mcp_app:
        combined = assemble_combined(rest_app, a2a_app, mcp_app, cors_origins=cors_origins)
        app: Any = combined
        if auth:
            from flowvane.api.auth import apply_rest_auth

            # A2A and MCP self-authenticate inside their mounted sub-apps, so the
            # parent only needs to guard the lifted REST module routes; exempt the
            # sub-app prefixes (and MCP's health/metrics) to avoid double-gating.
            app = apply_rest_auth(
                combined,
                mcp_auth,
                extra_exempt_prefixes={"/a2a", "/mcp", "/health", "/metrics", "/.well-known"},
            )
        config = uvicorn.Config(app, host=host, port=port, log_level=(log_level or "info").lower())

        # Run the scheduler poll loop in this same process/event loop (single
        # SQLite writer) for the lifetime of the server; clusters use worker.
        scheduler_obj = None
        if scheduler:
            from flowvane.scheduler.internal import InternalScheduler

            factory = getattr(registry, "apflow_session_factory", None)
            scheduler_obj = (
                InternalScheduler(session_factory=factory) if factory else InternalScheduler()
            )
            await scheduler_obj.start()
        try:
            async with rest_app.router.lifespan_context(rest_app):
                await uvicorn.Server(config).serve()
        finally:
            if scheduler_obj is not None:
                await scheduler_obj.stop()


def serve_all(
    registry: Registry,
    *,
    host: str = "127.0.0.1",
    port: int = 8000,
    title: str = "FlowVane",
    version: str = "",
    description: str = "FlowVane AI-Perceivable Distributed Orchestration",
    cors_origins: Optional[list[str]] = None,
    log_level: Optional[str] = None,
    explorer: bool = False,
    metrics: bool = False,
    sys_modules: bool = False,
    push_notifications: bool = False,
    webhook: bool = False,
    webhook_secret: Optional[str] = None,
    auth: bool = False,
    scheduler: bool = False,
    approval_handler: ApprovalHandler | None = None,
    audit_sink: AuditSink | None = None,
) -> None:
    """Build and run the unified REST + A2A + MCP server on one port (blocking)."""
    asyncio.run(
        _serve_all_async(
            registry,
            host=host,
            port=port,
            title=title,
            version=version,
            description=description,
            cors_origins=cors_origins,
            log_level=log_level,
            explorer=explorer,
            metrics=metrics,
            sys_modules=sys_modules,
            push_notifications=push_notifications,
            webhook=webhook,
            webhook_secret=webhook_secret,
            auth=auth,
            scheduler=scheduler,
            approval_handler=approval_handler,
            audit_sink=audit_sink,
        )
    )
