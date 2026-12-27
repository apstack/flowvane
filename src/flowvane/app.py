"""
Application bootstrap for FlowVane.

Provides create_app() factory that initializes the full FlowVane stack:
session → TaskManager → TaskCreator → TaskRepository → apcore Registry.

Used by CLI entry points (serve, mcp) and can be called programmatically.
"""

from typing import TYPE_CHECKING, Optional, Union

from flowvane.core.config_manager import get_config_manager
from flowvane.logger import get_logger

if TYPE_CHECKING:
    from apcore_kit.core import Registry
    from sqlalchemy.ext.asyncio import AsyncSession
    from sqlalchemy.orm import Session

    from flowvane.core.distributed.runtime import DistributedRuntime
    from flowvane.core.execution.context import ExecutionServices
    from flowvane.core.execution.task_creator import TaskCreator
    from flowvane.core.execution.task_manager import TaskManager
    from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository

logger = get_logger(__name__)


def _execution_services(session: "Union[Session, AsyncSession]") -> "ExecutionServices":
    from flowvane.core.execution.context import ExecutionServices
    from flowvane.durability import CircuitBreakerRegistry
    from flowvane.governance import PolicyEngine

    services = session.info.get("flowvane_execution")
    if not isinstance(services, ExecutionServices):
        services = ExecutionServices(PolicyEngine(), CircuitBreakerRegistry())
        session.info["flowvane_execution"] = services
    return services


class FlowVaneApp:
    """Initialized FlowVane application with all components wired."""

    def __init__(
        self,
        session: "Union[Session, AsyncSession]",
        task_manager: "TaskManager",
        task_creator: "TaskCreator",
        task_repository: "TaskRepository",
        registry: "Registry",
        distributed_runtime: "Optional[DistributedRuntime]" = None,
    ) -> None:
        self.session = session
        services = _execution_services(session)
        self.policy_engine = services.policy_engine
        self.circuit_breaker_registry = services.circuit_breaker_registry
        self.task_manager = task_manager
        self.task_creator = task_creator
        self.task_repository = task_repository
        from apcore.perception import ErrorHistory
        from apcore_kit.ops import MetricsCollector

        self.registry = registry
        self.metrics = MetricsCollector()
        self.error_history = ErrorHistory()
        setattr(registry, "flowvane_metrics", self.metrics)
        setattr(registry, "flowvane_error_history", self.error_history)
        from flowvane.core.storage.session import session_factory_for

        self.session_factory = session_factory_for(session)
        # Set only in cluster mode; the caller's event loop awaits its start().
        self.distributed_runtime = distributed_runtime


def create_app(
    connection_string: Optional[str] = None,
    namespace: str = "flowvane",
    cluster: bool = False,
) -> FlowVaneApp:
    """Create and initialize the full flowvane application stack.

    Bootstraps: session → TaskManager → TaskCreator → TaskRepository → Registry.

    Args:
        connection_string: Database connection string. If None, uses defaults
            (FLOWVANE_DATABASE_URL env var, or SQLite file).
        namespace: apcore module namespace (default: "flowvane").

    Returns:
        FlowVaneApp with all components ready to use.

    Example:
        app = create_app()
        # Start A2A server
        from apcore_kit.a2a import serve
        from flowvane.bridge.governance import create_governed_executor, open_network_audit
        from flowvane.bridge.protocol import PublicExecutor
        serve(
            PublicExecutor(
                create_governed_executor(app.registry, audit_sink=open_network_audit())
            ),
            host="127.0.0.1",
            name="FlowVane",
        )
    """
    from flowvane.core.storage.factory import create_session
    from flowvane.core.storage.sqlalchemy.task_repository import TaskRepository
    from flowvane.core.execution.task_creator import TaskCreator
    from flowvane.core.execution.task_manager import TaskManager
    from flowvane.bridge import create_flowvane_registry
    from flowvane.durability import CheckpointManager, RetryManager
    from flowvane.governance import BudgetManager

    # Resolve connection string
    if connection_string is None:
        from flowvane.core.storage.factory import _get_database_url_from_env

        cm = get_config_manager()
        connection_string = cm.get("storage.connection_string") or _get_database_url_from_env()

    # Create session
    session = create_session(connection_string=connection_string)
    logger.info("Database session created")

    # Create core components
    task_repository = TaskRepository(session)
    task_creator = TaskCreator(session)

    # Create durability components
    checkpoint_manager = CheckpointManager(session)
    retry_manager = RetryManager(checkpoint_manager=checkpoint_manager)
    services = _execution_services(session)
    circuit_breaker_registry = services.circuit_breaker_registry

    # Create governance components
    budget_manager = BudgetManager(task_repository)
    policy_engine = services.policy_engine

    # Create task manager with durability + governance
    task_manager = TaskManager(
        session,
        checkpoint_manager=checkpoint_manager,
        retry_manager=retry_manager,
        circuit_breaker_registry=circuit_breaker_registry,
        budget_manager=budget_manager,
        policy_engine=policy_engine,
    )
    logger.info("TaskManager initialized with durability + governance")

    # Keep the legacy defaults for standalone sessions. Application sessions
    # always resolve their own services, even after another app starts.
    from flowvane.core.config import (
        set_circuit_breaker_registry,
        set_durability_enabled,
        set_governance_enabled,
        set_policy_engine,
    )

    set_policy_engine(policy_engine)
    set_governance_enabled(True)
    set_circuit_breaker_registry(circuit_breaker_registry)
    set_durability_enabled(True)

    # Create apcore registry
    registry = create_flowvane_registry(
        task_manager=task_manager,
        task_creator=task_creator,
        task_repository=task_repository,
        namespace=namespace,
        required_modules=get_config_manager().get("service.required_modules", []),
        required_schema_versions=get_config_manager().get("service.required_schema_versions", {}),
    )
    from flowvane.bridge.session import SessionBoundModule
    from flowvane.bridge.module_adapter import ExecutableTaskModuleAdapter
    from flowvane.core.storage.session import session_factory_for

    factory = session_factory_for(session)
    setattr(registry, "apflow_session_factory", factory)
    for module_id in list(registry.list()):
        module = registry.get(module_id)
        if isinstance(module, ExecutableTaskModuleAdapter) or module_id.startswith(
            (
                f"{namespace}.cluster.",
                f"{namespace}.task.",
                f"{namespace}.schedule.",
                f"{namespace}.budget.",
                f"{namespace}.run.",
                f"{namespace}.usage.",
            )
        ):
            registry.unregister(module_id)
            registry.register(module_id, SessionBoundModule(module, factory, registry))
    logger.info(f"apcore Registry populated ({len(list(registry.list()))} modules)")

    # Construct the distributed runtime if cluster mode. create_app() is
    # synchronous and cannot await runtime.start(); the caller's event loop
    # (the `flowvane worker` command) is responsible for awaiting start(). We
    # construct it here with the correct contract via
    # DistributedRuntime.from_session() and expose it on the app. Because cluster
    # mode was explicitly requested, failures here propagate rather than being
    # swallowed into a silently degraded single-node app.
    distributed_runtime = None
    if cluster:
        from flowvane.core.distributed.config import DistributedConfig, is_postgresql
        from flowvane.core.distributed.runtime import DistributedRuntime

        if not is_postgresql(session):
            raise ValueError(
                "Cluster mode requires a PostgreSQL database, but the configured "
                "connection is not PostgreSQL. Use a postgresql:// connection string."
            )

        dist_config = DistributedConfig.from_env()
        dist_config.enabled = True
        dist_config.validate_and_initialize()
        distributed_runtime = DistributedRuntime.from_session(session, dist_config)
        logger.info(f"Distributed runtime initialized (node: {dist_config.node_id})")

    return FlowVaneApp(
        session=session,
        task_manager=task_manager,
        task_creator=task_creator,
        task_repository=task_repository,
        registry=registry,
        distributed_runtime=distributed_runtime,
    )


def create_cli_registry() -> "Registry":
    """Discover CLI metadata without opening or migrating a database."""
    from flowvane.bridge import create_flowvane_registry

    application: list[FlowVaneApp] = []

    class LazyComponent:
        def __init__(self, name: str) -> None:
            self.name = name

        def __getattr__(self, name: str) -> object:
            if not application:
                application.append(create_app())
            return getattr(getattr(application[0], self.name), name)

    return create_flowvane_registry(
        task_manager=LazyComponent("task_manager"),
        task_creator=LazyComponent("task_creator"),
        task_repository=LazyComponent("task_repository"),
    )


ApflowApp = FlowVaneApp
