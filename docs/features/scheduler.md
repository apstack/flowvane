---
description: Feature specification for the built-in FlowVane scheduler, schedule modules, webhook triggers, and run history.
---

# Feature Spec: Built-in Scheduler (F-013)

**Feature ID:** F-013
**Priority:** P1
**Phase:** Phase 4 (0.22.0)
**Tech Design Reference:** [apcore Bridge (F-002)](apcore-bridge.md), [REST / HTTP API (F-012)](rest-api.md)

---

## Overview

FlowVane's built-in scheduler polls the database for scheduled tasks that are due and fires
them via direct database access, using asyncio for lightweight single-node scheduling
without external dependencies.

The scheduler uses a **clone-per-fire** model: each due schedule is cloned into a fresh
pending **run instance** and that instance is executed — the recurring definition itself
never executes, it only advances its schedule (see [Run History](#run-history-clone-per-fire)).
This gives per-fire history and matches the distributed one-task-id-per-run model.

The scheduler operates as a **pull-based** loop: it wakes at a configurable interval and
fetches tasks whose `next_run_at` has passed. This complements the **push-based** path:
external tools (cron, Kubernetes CronJob, Temporal) call `POST /modules/schedule.trigger` or
the `POST /webhook/trigger/{task_id}` endpoint to fire a task on demand.

A process keeps an active-task set to avoid queuing the same definition twice.
The database serializes dispatch across pollers and webhook requests. For multi-node
clusters, use [distributed scheduling](#distributed-scheduling-cluster) with PostgreSQL.

---

## CLI: `flowvane scheduler`

Run the poll loop in the foreground until interrupted (Ctrl+C).

```bash
flowvane scheduler [OPTIONS]
```

### Options

| Option | Type | Default | Description |
|---|---|---|---|
| `--poll-interval` | int | 60 | Seconds between due-task checks |
| `--max-concurrent` | int | 10 | Max tasks to execute concurrently |
| `--user-id` | string | None | Only process this user's scheduled tasks |
| `--task-timeout` | int | 3600 | Per-task execution timeout (seconds) |
| `--db` | string | None | Database connection string (overrides env/config) |
| `--verbose` | flag | False | Print each task execution result to the console |
| `--log-level` | string | None | Log level: DEBUG / INFO / WARNING / ERROR |

### Task deadlines

Each scheduled task gets a fresh timeout for each executor invocation. Set
`params.task_timeout` to a positive number of seconds to override the scheduler
default for one node. The scheduler saves the effective value on the cloned
tasks before dispatch, so workers and `task.get` see the same value. Directly
submitted tasks can also set this field. Without it, direct submissions have
no framework deadline. Executor-specific network timeouts remain independent.

Invalid deadlines are rejected on creation and update. When a stored schedule
contains invalid task parameters, the scheduler pauses it without consuming
the occurrence. Correct the parameters and enable the schedule again.

At the deadline, FlowVane signals cancellation and allows up to one second
for executor cleanup. Partial usage reports leave the budget reservation
unresolved until the final receipt arrives. The task fails with `TASK_TIMEOUT`.
A thread or remote operation can continue after local cancellation, so the
attempt retains an unknown outcome
and the Run requires reconciliation before replay. Executors must yield to
the event loop and should implement cooperative cancellation.

### Usage examples

```bash
# Check every 30 seconds, run up to 5 tasks concurrently
flowvane scheduler --poll-interval 30 --max-concurrent 5

# Restrict to a single user and print results
flowvane scheduler --user-id alice --verbose

# Override the database and enable debug logging
flowvane scheduler --db sqlite:///./tasks.db --log-level DEBUG
```

The CLI creates one application and uses its session factory for polling,
dispatch, and execution. `--db` overrides application configuration. Without
`--db`, the scheduler uses the same database selection as `create_app()`.

**Execution path:** The scheduler reads due tasks directly from the database. It no
longer has a REST/API execution mode, so `FLOWVANE_API_SERVER_URL` does not affect the
scheduler loop.

---

## Schedule Modules

Six modules are registered under `flowvane.schedule.*` and are accessible over REST,
MCP, A2A, and the CLI. Together they form the scheduling lifecycle:

```
schedule.set → built-in poll or schedule.trigger → schedule.history
             → schedule.due → external execution → schedule.complete

schedule.export_ical → calendar feed
```

### `schedule.set`

Configure (or update) a task's schedule and compute its first next run time.

**Inputs:**

| Field | Type | Required | Description |
|---|---|---|---|
| `task_id` | string | yes | Task to configure |
| `schedule_type` | string | yes | Schedule kind, e.g. `cron` or `interval` |
| `schedule_expression` | string | yes | Cron expression or interval spec |
| `schedule_enabled` | boolean | no (default: `true`) | Enable or disable the schedule |
| `max_runs` | integer (≥1) | no | Optional cap on total run count |

**Returns:** Updated task dict (full task fields including `next_run_at`).

**Behavior:** Validates the expression against `ScheduleCalculator` before writing.
Raises `ValueError` for an invalid type/expression; raises `KeyError` if the task
does not exist.

---

### `schedule.due`

List scheduled tasks whose `next_run_at` has arrived. Designed for external schedulers
that want to poll and execute tasks themselves.

**Inputs:**

| Field | Type | Required | Description |
|---|---|---|---|
| `user_id` | string | no | Filter to this user's tasks |
| `limit` | integer (1–1000) | no (default: 100) | Maximum tasks to return |

**Returns:** `{"tasks": [...], "count": N}` — each task includes `id`, `name`,
`schedule_type`, `schedule_expression`, `next_run_at`.

**Annotations:** readonly, idempotent, paginated.

---

### `schedule.trigger`

Trigger a scheduled task to fire now. This is the registry-native form of the
inbound webhook: external schedulers (cron, Kubernetes CronJob, Temporal) call it
to push-fire a task, complementing the built-in poll loop's pull model. Internally
it uses `WebhookGateway` to commit a fresh run and the next schedule time together,
then executes that run. The synchronous response includes the `run_id`. No additional
`schedule.complete` call is needed.

**Inputs:**

| Field | Type | Required | Description |
|---|---|---|---|
| `task_id` | string | yes | Task ID to trigger |
| `user_id` | string | no | Optional owner check; rejects tasks owned by others |
| `async_execution` | boolean | no (default: `false`) | Return immediately and run in the background |

**Returns (synchronous):** `{"success": bool, "status": str, "task_id": str, "run_id": str, "result": ..., "error": str|null, "children": [...]}` — `task_id` is the definition, `run_id` is the executed run instance.

**Returns (async):** `{"success": true, "status": "triggered", "task_id": str, "message": "..."}`.

**Behavior:** Raises `KeyError` if the task does not exist (REST maps this to 404).
Synchronous mode (the default) waits for the full task tree to complete before returning.
Async mode fires the execution as a background task and returns immediately.

---

### `schedule.complete`

Record a scheduled run as complete and advance the next run time. Used by external
schedulers to report back after executing a task themselves (pull-execute model).

**Inputs:**

| Field | Type | Required | Description |
|---|---|---|---|
| `task_id` | string | yes | Task ID |
| `success` | boolean | no (default: `true`) | Whether the run succeeded |
| `error` | string | no | Error message if the run failed |
| `calculate_next_run` | boolean | no (default: `true`) | Recompute next run time |

**Returns:** Updated task dict.

**Behavior:** Raises `KeyError` if the task does not exist. Raises `RuntimeError` if
the task exists but the schedule completion fails (e.g. corrupt schedule configuration).

---

### `schedule.history`

List a scheduled definition's run-history snapshots (see
[Run History](#run-history-clone-per-fire)), newest first.

**Inputs:**

| Field | Type | Required | Description |
|---|---|---|---|
| `task_id` | string | yes | Scheduled task definition ID |
| `limit` | integer (1–1000) | no (default: 100) | Max runs to return |
| `offset` | integer (≥0) | no (default: 0) | Number of runs to skip (pagination) |

**Returns:** `{"runs": [{"id", "status", "result", "error", "token_usage", "created_at", "started_at", "completed_at"}, ...], "count": int}`.

**Behavior:** Raises `KeyError` if the definition does not exist.

**Annotations:** readonly, idempotent, paginated.

---

### `schedule.export_ical`

Export scheduled tasks as an iCalendar (`.ics`) feed for display in calendar
applications.

**Inputs:**

| Field | Type | Required | Description |
|---|---|---|---|
| `user_id` | string | no | Filter to this user's tasks |
| `schedule_type` | string | no | Filter by schedule type |
| `enabled_only` | boolean | no (default: `true`) | Include only enabled schedules |
| `limit` | integer (1–1000) | no (default: 100) | Max tasks to include |
| `base_url` | string | no | Base URL for task deep-links in the feed |

**Returns:** `{"ical": "<iCal text>", "format": "text/calendar"}`.

**Annotations:** readonly, idempotent.

---

## Run History (Clone-per-fire)

The scheduler uses a **clone-per-fire** model: instead of executing the scheduled task in
place (which would overwrite the previous `result` and leave no history), each fire
**clones the definition into a fresh run instance and executes that instance**. The
definition itself never executes — it only advances its schedule. The set of run
instances *is* the history, including each fire's `token_usage`.

This is not just for history: it is the model the distributed execution stack requires.
Lease, idempotency, and checkpoint all key on `task_id` assuming a task is executed once,
so a recurring in-place task would break them. A fresh clone per fire is a normal
one-shot task the distributed machinery already handles — see
[Task Orchestration › System-generated Origin](../architecture/task-orchestration.md#system-generated-origin-scheduled_run).

### Design

Both the built-in poll loop and `schedule.trigger` use the same dispatch transaction.

1. Lock the definition. A poll rechecks eligibility and matches the exact
   `next_run_at` it observed before queuing the task. A trigger can fire early.
2. Clone the definition's tree into a fresh pending run with
   `origin_type=scheduled_run`. Clear scheduling on the clone and retain the
   source reference for history.
3. Commit the clone, `run_count`, `last_run_at`, and the next slot together.
   If creation or schedule advancement fails, roll back all changes. A one-time
   schedule remains eligible for a later poll.
4. Execute the committed clone locally or leave it pending for a distributed worker.
   An executor failure remains visible in run history and consumes the occurrence.

Reuses the existing Copy/Mixed clone engine (`_clone_task_tree`) — no new table, and no
`is_template` / `template_id` columns.

### Querying history

```sql
-- Every run of a scheduled definition, newest first
SELECT * FROM apflow_tasks
WHERE original_task_id = :definition_id AND origin_type = 'scheduled_run'
ORDER BY created_at DESC;
```

`TaskRepository.list_scheduled_runs(task_id, limit, offset)` wraps this query, exposed as
the [`schedule.history`](#schedulehistory) module (and therefore as `flowvane schedule
history`, plus REST/MCP/A2A). Each row carries that fire's `result`, `status`, `error`,
and `token_usage`.

**Storage note:** history accumulates one run-tree per fire. High-frequency schedules
should apply a retention policy (prune by age or keep the most recent N) rather than
retaining every run indefinitely.

---

## Distributed Scheduling (cluster)

In a multi-node cluster, scheduling and execution are decoupled:

- **The elected leader** runs a *dispatch-only* scheduler. On each due schedule it
  instantiates a fresh pending run instance (`instantiate_scheduled_run`) and advances the
  definition's schedule. The initial leader only dispatches. An `auto` worker
  promoted to leader keeps its execution loop active to preserve in-flight work
  and serve the queue even if it becomes the last remaining node.
- **Workers** across the cluster lease the pending run instances (`status=pending`) and
  execute them, using the existing lease / idempotency / checkpoint machinery. Each run is
  a distinct `task_id`, so those primitives work unchanged — the reason clone-per-fire is
  the distributed-native model.

```bash
# Each node: a worker that also participates in leader election; the leader dispatches.
flowvane worker --db postgresql://… --scheduler
```

Configuration (env or `DistributedConfig`):

| Setting | Env | Default | Description |
|---|---|---|---|
| `scheduling_enabled` | `FLOWVANE_CLUSTER_SCHEDULING` | `false` | Leader runs the dispatch scheduler |
| `scheduler_poll_interval_seconds` | `FLOWVANE_SCHEDULER_POLL_INTERVAL` | `30` | Seconds between due-schedule checks |

When the leader loses its lease or shuts down, its dispatch scheduler stops.
Surviving `auto` workers periodically retry election with jitter. The new leader
runs its scheduler against the same PostgreSQL database selected by `--db`.

**Boundary:** distributed execution of a run *tree* (children, cross-node dependency
ordering) is the worker runtime's existing responsibility; the scheduler only produces the
pending run instances.

### Duplicate-dispatch safety (effectively-once)

A queued poll carries its observed slot through the concurrency queue.
If a peer advanced or disabled that schedule, the stale poll skips it. The leader
also checks its lease before polling, when the queued task starts, and before commit.

An occurrence key derived from the definition ID and `next_run_at` is stored on
the run root. Migration `005` enforces uniqueness for non-null keys. A webhook
that observes a slot uses the same key, even when execution is queued. A fresh
manual request can fire the next slot early. Requests without a slot are distinct.

The scheduler advances a slot left behind by an older scheduler only when a
matching scheduled run already exists. This recovery does not increment the run
count again. Worker leases coordinate execution of the committed run. External
side effects still require idempotent consumers.

---

## Cross-node diagnosis and failure drills

PostgreSQL provides the time for worker leases, leader election and node
heartbeats. Polling, slot admission and schedule advancement also use the
database clock. A distributed scheduler checks its current leader token in the
same transaction as the schedule update and holds a shared lock through commit.
Run matching versions on all nodes. Keep clocks synchronized for schedule
expressions and application timestamps.

Use a trusted local CLI configured for the shared database, or call
`flowvane.cluster.status` as an administrator through an authenticated service.

```bash
flowvane cluster status
flowvane cluster status --task-id RUN_ROOT_ID
flowvane run diagnose --run-id RUN_ROOT_ID
```

Compare `leader_node_id`, each node's `heartbeat_age_seconds` and
`active_leases` / `expired_leases` across samples. A missing leader during
lease expiry is expected until the next successful election. Use identical
`FLOWVANE_NODE_STALE_THRESHOLD` and `FLOWVANE_NODE_DEAD_THRESHOLD` on workers
and monitoring clients. The observer also ages recorded health during an election.
Each registered node includes `events_last_5m` counts for started, completed,
failed and reconciliation events across all worker jobs. A task filter adds
up to 50 recent events for that task, newest first. Only the
timestamp, event type and node ID are exposed. Recovery events name the
interrupted owner. Events are best effort. Verify the Run and invocation records
before retrying any work with unknown delivery.

### PostgreSQL primary replacement

Configure all workers with a stable writable endpoint. FlowVane elects the
scheduler leader. The database operator or cluster manager owns fencing the
old PostgreSQL primary, promoting the standby and moving the endpoint.
To test acknowledged writes, check that the standby is streaming in sync
mode and that the writer uses `synchronous_commit = remote_apply` before
injecting a failure. Rebuild redundancy before the next test.

Exercise both a brief outage and one longer than the worker lease. Include
an invocation that returns during the outage. A surviving lease may still
complete on the new primary. If storage cannot confirm the outcome, compare
the `reconciliation_required` run with its invocation history and external
receipts before retrying. Check for active attempts without a live owner,
duplicate scheduled occurrences and leftover leases after the queue drains.

### Reproducible PostgreSQL drill

Install the dev and postgres extras and set `FLOWVANE_TEST_POSTGRES_URL` to a
dedicated test server whose test role can create databases. The fixture creates
and drops a unique database. Use the following command for a ten-minute load
phase at six synthetic tasks per second.

```bash
FLOWVANE_SOAK_SECONDS=600 FLOWVANE_SOAK_RATE=6 uv run --no-sync pytest -m slow --log-cli-level=INFO tests/integration/test_postgres_soak.py
```

The drill starts four local worker processes. It kills a worker during an
invocation, verifies reconciliation, kills the leader and checks that one
due schedule produces exactly one run. The load phase checks attempt counts,
unique task IDs and lease drainage. Each minute the test reports cumulative
completion events, participating workers and the 95th percentile of elapsed
time from task creation to completion in seconds. CI runs a shorter load phase.

For an isolated multi-host drill, use the same disposable database and a
unique `FLOWVANE_NODE_ID` for each test worker. Start each with
`flowvane worker --db "$DRILL_DATABASE" --scheduler`. Disconnect only the
test leader from the database, observe takeover from a separate node and
restore connectivity. Confirm that the old leader rejoins without taking over
a live lease, that a due slot produced only one clone and that no unknown
invocation was replayed. Stop test processes before database cleanup.

A network partition can leave half-open connections on the PostgreSQL server
after client processes exit. For short local drills, set the following defaults
on the disposable database before starting the test workers. The values below
use seconds for idle time and probe interval. Use settings appropriate to your
network for production. Client connection timeouts alone cannot release these
server sessions.

```sql
ALTER DATABASE drill_database SET tcp_keepalives_idle = 5;
ALTER DATABASE drill_database SET tcp_keepalives_interval = 1;
ALTER DATABASE drill_database SET tcp_keepalives_count = 3;
```

Check `pg_stat_activity` for remaining test connections before dropping the
disposable database. A database session and an orchestration lease have separate
lifetimes.

## Integration with REST / Unified Server

The built-in scheduler can be embedded in the REST or unified server process so it
shares the same event loop (and SQLite single writer), removing the need for a
separate scheduler process.

```bash
# REST server with embedded poll loop
flowvane rest --scheduler

# Unified REST + A2A + MCP server with embedded poll loop
flowvane serve --all --auth --scheduler
```

`--scheduler` requires `--all` when used with `flowvane serve`: the A2A-only path runs
`apcore-a2a`'s blocking serve, which provides no event-loop hook for the poll loop.
When that combination is not available, run `flowvane scheduler` as a standalone process.

### Inbound webhook (optional)

An HTTP webhook endpoint for external push triggers is mounted separately:

```bash
flowvane rest --webhook --webhook-secret <hmac-secret>
flowvane serve --all --auth --webhook --webhook-secret <hmac-secret>
```

The webhook path (`POST /webhook/trigger/{task_id}`) is JWT-exempt and carries its
own HMAC-SHA256 credential. Under `--auth`, providing `--webhook-secret` is required
— omitting it would leave the endpoint unauthenticated while `--auth` protects the
rest of the surface.

---

## Example Workflow

```bash
# Terminal 1: start the REST server with an embedded scheduler
flowvane rest --scheduler --verbose

# Terminal 2: create a task (must exist before scheduling it)
curl -s -X POST http://localhost:8080/modules/task.create \
  -H "Content-Type: application/json" \
  -d '{"name": "daily-report"}' | jq .id
# -> "abc-123"

# Configure the task to run every day at 09:00
curl -s -X POST http://localhost:8080/modules/schedule.set \
  -H "Content-Type: application/json" \
  -d '{
    "task_id": "abc-123",
    "schedule_type": "cron",
    "schedule_expression": "0 9 * * *"
  }' | jq .next_run_at

# Trigger the task immediately (push mode, without waiting for the poll loop)
curl -s -X POST http://localhost:8080/modules/schedule.trigger \
  -H "Content-Type: application/json" \
  -d '{"task_id": "abc-123"}' | jq .

# Export schedules as iCal for a calendar application
curl -s -X POST http://localhost:8080/modules/schedule.export_ical \
  -H "Content-Type: application/json" \
  -d '{"base_url": "http://localhost:8080"}' | jq -r .ical
```

The poll loop (embedded via `--scheduler`) and the push trigger (`schedule.trigger`)
are independent execution paths for the same task. Use the poll loop for automatic
periodic execution; use the push trigger for on-demand or externally-controlled runs.
