# FlowVane

**AI-Perceivable Distributed Orchestration**

FlowVane is a distributed task orchestration engine with capabilities that AI agents can discover and invoke through the APCore module standard.

## The Tesla Analogy

Think of Tesla's Full Self-Driving (FSD):

```
Tesla = Traditional car systems (brakes, steering, battery management)
        + FSD (the AI brain that perceives and controls everything)

        The braking system doesn't need to be "smart."
        But it must be perceivable and controllable by FSD.

FlowVane = Traditional orchestration (dependency graphs, priority scheduling,
         distributed coordination)
        + apcore (makes every capability AI-perceivable)

        Task orchestration doesn't need AI.
        But it must be perceivable and invocable by AI agents.
```

FlowVane gives AI agents an orchestration engine they can discover and invoke.

<a id="what-flowvane-is-and-is-not"></a>

## FlowVane product scope

| FlowVane capabilities | Scope boundaries |
|---|---|
| A distributed orchestration engine | An AI agent framework |
| AI-perceivable via apcore | An AI/LLM product |
| Deterministic, reliable task coordination | A competitor to LangGraph/CrewAI |
| The "car systems" that AI agents control | The "FSD brain" itself |

## Requirements

- Python >= 3.11

## Install

```bash
python -m pip install .
```

Use `flowvane` for Python imports and the CLI. Update submodule imports such as `apflow.app` to `flowvane.app`.

When upgrading from APFlow, install FlowVane in a new virtual environment and use the `flowvane` command. Keep the two distributions in separate environments because both install an `apflow` command. See the [APFlow upgrade instructions](docs/getting-started/installation.md#upgrading-from-apflow) for recovery steps if that command has disappeared.

## Quick Start

```python
from flowvane import TaskManager, create_session
from flowvane.app import create_app

# One line to bootstrap the full stack
app = create_app()

# Start A2A server — AI agents can now discover and invoke orchestration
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
```

```bash
# Or from the command line
flowvane serve              # A2A HTTP server
flowvane serve --explorer   # With Explorer UI
flowvane serve --all --auth # Unified REST + A2A + MCP on one port (/, /a2a, /mcp)
flowvane worker --db <postgres-url>  # Start distributed worker node (requires PostgreSQL)
flowvane rest               # REST/HTTP API + OpenAPI docs at /docs (default :8080)
flowvane scheduler          # Run the internal poll-based scheduler (foreground process)
flowvane dispatcher --db <database-url>  # Execute durably submitted roots
flowvane task submit --task-id <root-id> # Accept a root for background execution
flowvane run get --run-id <root-id>      # Inspect a Run and its retry lineage
flowvane run retry --run-id <old-root-id> --idempotency-key <operation-key>
flowvane budget scope --scope <name> --limit-tokens 10000
flowvane usage events --after-index 0 --limit 100
flowvane mcp                # MCP server (stdio, for Claude/Cursor)
flowvane mcp --transport streamable-http --auth --approval  # HTTP + async human-approval workflow
flowvane info               # Show version, config, and registered modules
```

FlowVane uses APCore Governed Assembly across its protocol surfaces. Operations
such as `task.execute` and `task.cancel` require a configured
`ApprovalHandler`. REST integrations pass it as
`build_rest_app(registry, approval_handler=handler)`. HTTP launchers bind to
loopback by default. MCP over HTTP and the unified server require `--auth`
and a JWT verification key on every bind. Other HTTP launchers require
`--auth` on non-loopback binds.


## Core Capabilities

### Task Orchestration (Dual Model: Structure Tree + Execution DAG)

FlowVane uses a **dual model**. The structure tree (`parent_id`) organizes tasks, and the execution DAG (`dependencies`) determines execution order.

```
parent_id    → Structure: copy, link, archive, progress aggregation
dependencies → Execution: parallel scheduling, fan-in, result injection
```

```python
from flowvane.app import create_app
from flowvane.core.execution.task_executor import TaskExecutor

app = create_app(connection_string="sqlite:///:memory:")
aggregate = {"executor_id": "aggregate_results_executor"}
tasks = [
    {"id": "merge", "name": "Merge", "params": aggregate, "dependencies": ["a", "b"]},
    {"id": "a", "name": "Step A", "parent_id": "merge", "params": aggregate,
     "inputs": {"count": 2}},
    {"id": "b", "name": "Step B", "parent_id": "merge", "params": aggregate,
     "inputs": {"count": 3}},
]
tree = await app.task_creator.create_task_tree_from_array(tasks)
result = await TaskExecutor().execute_task_by_id(tree.task.id, db_session=app.session)
assert result["result"]["result_count"] == 2
```

Each Run captures one structural tree. All dependency IDs must belong to that
tree, including optional references. Use a Link inside the tree to consume a
completed result from another tree.

### Five Task Creation Modes

| Mode | Method | When to use |
|------|--------|-------------|
| **Create** | `create_task_tree_from_array()` | Build a new workflow from scratch |
| **Link** | `from_link()` | Reference a completed workflow (read-only, low storage) |
| **Copy** | `from_copy()` | Clone a workflow with modifications (re-run with new params) |
| **Archive** | `from_archive()` | Freeze an existing completed workflow in place (audit, compliance) |
| **Mixed** | `from_mixed()` | Partial copy + partial link (re-run only changed steps) |

See [Task Orchestration Architecture](docs/architecture/task-orchestration.md) for the full design rationale.

### Durable Execution

Durable submission receipts, immutable accepted Runs, classified retries with
backoff, and circuit breakers per executor. `run retry` creates a new Run and
reuses confirmed completed results; submit its new root to execute it. Historical
trees cannot be resumed in place. Checkpoint restoration is executor-specific
within an active Run. Unknown remote outcomes require receipt verification and
explicit replay authorization.

CLI module commands use the local database configured by `FLOWVANE_DATABASE_URL`.
For standalone CLI/MCP/A2A submission, run a dispatcher against that same database;
REST and the unified server already run one during their application lifespan.
See the [durable submission and recovery guide](docs/features/rest-api.md#durable-submission-and-recovery).

### Cost Governance

Shared token-budget reservations, evidenced reconciliation, model downgrade
chains, and policy enforcement (block/downgrade/notify). Immutable usage events
support delivery through `usage events` and `usage ack`. Consumers commit and
deduplicate receipts with their business writes before acknowledging; pricing,
credits, refunds, and wallets belong to the consuming application.
See [budget and usage operations](docs/features/cost-governance.md#public-budget-and-usage-operations).

### Distributed Coordination

Leader election, task leasing, worker management — scales from single process to multi-node cluster.

### AI-Perceivable (via apcore)

Every orchestration capability is automatically exposed as an apcore Module:
- **MCP** — AI agents (Claude, Cursor) discover and call orchestration tools
- **A2A** — Other services invoke orchestration via HTTP
- **CLI** — Humans operate orchestration from the terminal

See [MCP and A2A operations](docs/features/apcore-bridge.md#mcp-and-a2a-operations)
for discovery, request examples, embedded servers, and accounting constraints.

## Architecture

```
AI Agents / Services / Humans
    ↓ discover & invoke
    ↓
┌──────────────────────────────────────────────┐
│  FlowVane — AI-Perceivable Distributed       │
│           Orchestration Engine                │
│                                              │
│  ┌──── Protocol Exposure (APCore Kit) ─────┐ │
│  │ MCP · A2A · CLI                         │ │
│  │              ↕                          │ │
│  │       apcore Registry (Modules)         │ │
│  └──────────────┬──────────────────────────┘ │
│                 │                             │
│  ┌──────────────▼──────────────────────────┐ │
│  │  Orchestration Core                     │ │
│  │  TaskManager · TaskCreator · Scheduler  │ │
│  │  Dependency Graphs · Priority · DAG     │ │
│  ├─────────────────────────────────────────┤ │
│  │  Durability    │  Governance            │ │
│  │  Checkpoint    │  Budget · Policy       │ │
│  │  Retry         │  Model Downgrade       │ │
│  │  Circuit Break │  Usage Reporting       │ │
│  ├─────────────────────────────────────────┤ │
│  │  Infrastructure                         │ │
│  │  SQLite/PostgreSQL · Distributed Runtime│ │
│  │  ConfigManager · Adapters               │ │
│  └─────────────────────────────────────────┘ │
└──────────────────────────────────────────────┘
```

FlowVane embeds APCore so that AI agents can discover and invoke orchestration capabilities.

## Built-in Executors

| Executor | Purpose |
|----------|---------|
| RestExecutor | HTTP/REST API calls (example executor) |
| AggregateResultsExecutor | Combine results from dependency tasks |
| FlowVaneApiExecutor | Inter-instance orchestration (cluster) |
| SendEmailExecutor | Email notifications |

These are examples and utilities. The real executors are your AI agents, business logic, or any `ExecutableTask` implementation.

## Documentation

- [PRD](docs/prd.md) — Product requirements
- [Tech Design](docs/tech-design.md) — Architecture and design
- [Feature Specs](docs/features/overview.md) — Implementation specifications

## Contributing

Contributions welcome. Please open an issue or PR on GitHub.

### Development setup

```bash
# Install the package with development dependencies
# (pytest, ruff, black, pre-commit, apdev, ...).
pip install -e ".[dev]"

# Install the git hooks. Run this with the same interpreter that has the
# dev dependencies installed, so the generated hook points at the right Python.
pre-commit install
```

The pre-commit hooks call the `apdev` CLI (`check-chars`, `check-imports`) and
`ruff`; all of them come from the `dev` extra above. If you manage Python with
`pyenv`, run `pyenv rehash` after installing so the `apdev` shim lands on `PATH`.

### Releasing

After merging the version bump and `CHANGELOG.md` update into `main` and confirming CI passes:

```bash
uv run --no-sync apdev release -y
```

This builds and checks the distributions, pushes the `python/v<version>` tag, creates the GitHub Release (when `gh` or `GITHUB_TOKEN` is configured), and uploads to PyPI.

## License

Apache-2.0

## Links

- **Website**: [APStack — FlowVane](https://www.apstack.org/products/flowvane/) ([apstack.org](https://www.apstack.org/))
- **Documentation**: [FlowVane](https://flowvane.apstack.org/)
- **GitHub**: [apstack/flowvane](https://github.com/apstack/flowvane)
- **Previous releases**: [apflow on PyPI](https://pypi.org/project/apflow/)
