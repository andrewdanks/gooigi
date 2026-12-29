# CLI Reference

Gooigi provides nine subcommands via the `gooigi` console script (or `python -m gooigi`):

- `gooigi MODULE:CLASS` (or `gooigi run MODULE:CLASS`) — execute a task DAG locally or against a Temporal server.
- `gooigi plan MODULE:CLASS` — dry-run a static task DAG locally (no Temporal required) to see what would run vs skip.
- `gooigi worker` — run a long-lived Temporal worker process for a task queue.
- `gooigi ui` — launch the stateless Web UI server (`gooigi[ui]`).
- `gooigi runs` — list, inspect, cancel, and re-run DAG workflows.
- `gooigi backfills` — list, inspect, and cancel durable `BackfillWorkflow` runs.
- `gooigi schedule MODULE:CLASS` — create a Temporal Schedule for a recurring task.
- `gooigi schedules` — list, pause, unpause, trigger, and delete Temporal Schedules.
- `gooigi backfill MODULE:CLASS` — run a durable bounded-concurrency date/datetime backfill.

## Shared Connection Flags

All commands accept the same Temporal connection flags (with environment variable fallbacks):

| Flag | Env Var Fallback | Default | Description |
|---|---|---|---|
| `--target-host HOST` | `TEMPORAL_ADDRESS` | `localhost:7233` | Temporal frontend address. |
| `--namespace NS` | `TEMPORAL_NAMESPACE` | `default` | Temporal namespace. |
| `--tls` | `TEMPORAL_TLS` | `False` | Enable TLS when connecting to Temporal (`1`/`true`/`yes`, or auto-enabled with `--api-key`). |
| `--api-key TOKEN` | `TEMPORAL_API_KEY` | `None` | Temporal Cloud API key (implicitly enables TLS). |
| `--tls-cert PATH` | `TEMPORAL_TLS_CERT` | `None` | Client TLS certificate PEM file (mTLS). |
| `--tls-key PATH` | `TEMPORAL_TLS_KEY` | `None` | Client TLS private key PEM file (mTLS). |
| `--tls-ca PATH` | `TEMPORAL_TLS_CA` | `None` | Custom root CA certificate PEM file. |
| `--data-converter MODULE:ATTR` | `GOOIGI_DATA_CONVERTER` / `TEMPORAL_DATA_CONVERTER` | `None` | Custom Temporal `DataConverter` instance or zero-arg factory import path (e.g. `my_pkg.codec:converter`). |

## Running a Task (`gooigi MODULE:CLASS`)

```bash
gooigi MODULE:CLASS [OPTIONS]
```

| Flag | Default | Description |
|---|---|---|
| `--version` | — | Show the installed `gooigi` version and exit. |
| `--param KEY=VALUE` | `[]` | Task parameter coerced against the task's type annotations (`str` fields keep literal text such as `00123`; structured/untyped fields fall back to JSON parsing). Repeatable. |
| `--local` | `False` | Run against an ephemeral local Temporal dev server and embedded worker. |
| `--ui` | `False` | With `--local`, launch the optional Web UI server and keep it open after completion. |
| `--ui-host HOST` | `127.0.0.1` | Host interface for the embedded `--ui` server (non-loopback binds require guards). |
| `--ui-port PORT` | `8082` | Port for the embedded `--ui` server. |
| `--ui-read-only` | `False` | Run the embedded `--ui` server in read-only mode. |
| `--ui-allowed-modules PREFIX` | `None` | Restrict local Python imports in the embedded `--ui` server. Repeatable. |
| `--ui-allowed-hosts HOST` | `None` | Allowed HTTP `Host` header values for the embedded `--ui` server. Repeatable. |
| `--ui-unsafe-allow-all-modules` | `False` | Explicitly allow binding embedded `--ui` to a non-loopback host without guards. |
| `--workflow-id ID` | `None` | Explicit Temporal workflow ID for this DAG run (auto-generated when omitted). |
| `--task-queue QUEUE` | `default` | Temporal task queue. |
| `--resource NAME=CAPACITY` | `[]` | Configure global logical resource capacity (non-negative integer). Repeatable. |
| `--resource-manager-id ID` | `None` | Workflow ID for `ResourceManagerWorkflow` (defaults to `resource-manager` when `--resource` is passed; pass explicitly to attach to an existing resource manager without modifying its capacities). |
| `--deduplicate` | `False` | Derive a deterministic workflow ID from task identity and attach to any already-running execution (`USE_EXISTING`). |
| `--max-attempts N` | `1` | Default maximum attempts for task `run()` activities. |
| `--timeout-seconds SEC` | `3600` | Default start-to-close timeout in seconds for task `run()` activities. |
| `--no-fail-on-error` | `False` | Complete the Temporal workflow even if tasks fail (returns summary instead of failing the workflow). |
| `--force` | `False` | Bypass `is_complete()` pruning on the root task so it re-runs even when its output target already exists. |
| `--force-upstream` | `False` | Bypass `is_complete()` pruning on the root task and all non-`ExternalTask` upstream tasks. |
| `-v`, `--verbose` | `False` | Show all tasks in the execution summary without capping large sections. |

### Exit Codes

- `0`: All scheduled tasks succeeded or were already complete.
- `1`: One or more tasks failed or were blocked by an upstream failure (the execution summary is printed to stdout).
- `2`: Invalid CLI arguments or malformed `MODULE:CLASS`, `--param`, or `--resource` values.

### Examples

```bash
# Ephemeral local run with embedded Web UI
gooigi examples.demo_pipeline:DailyReport --local --ui \
  --param date=2026-01-15 \
  --param work_dir=/tmp/gooigi_cli \
  --resource db=2

# Run against a remote Temporal cluster with API key auth
gooigi my_company.pipelines:DailyRollup \
  --target-host my-ns.a1b2c.tmprl.cloud:7233 \
  --namespace my-ns.a1b2c \
  --api-key "$TEMPORAL_API_KEY" \
  --param date=2026-01-15
```

## Planning a DAG (`gooigi plan`)

Dry-run a task DAG locally without starting Temporal to preview which tasks will execute (`RUN`), which are already complete (`ALREADY_DONE`), and whether any `ExternalTask` targets are missing (`MISSING EXTERNAL`):

```bash
gooigi plan MODULE:CLASS [--param KEY=VALUE ...] [--force] [--force-upstream] [--json]
```

## Running a Worker (`gooigi worker`)

```bash
gooigi worker [OPTIONS]
```

| Flag | Default | Description |
|---|---|---|
| `--task-queue QUEUE` | `default` | Temporal task queue to poll. |
| `--no-workflows` | `False` | Run as a specialized activity-only worker pool (no Workflow polling). |
| `--max-concurrent-activities N` | `None` | Maximum concurrent activity executions on this worker process. |
| `--max-concurrent-workflow-tasks N` | `None` | Maximum concurrent workflow task executions on this worker process. |
| `--graceful-shutdown-seconds SEC` | `None` | Seconds to wait for in-flight activities to drain on `SIGTERM`/`SIGINT`. |
| `--resource NAME=CAPACITY` | `[]` | Ensure `ResourceManagerWorkflow` with these capacities. Repeatable. |
| `--resource-manager-id ID` | `resource-manager` | Workflow ID for `ResourceManagerWorkflow`. |
| `--lease-ttl-seconds SEC` | `3600.0` | Lease TTL for `ResourceManagerWorkflow` when initialized by this worker. |
| `--allowed-modules PREFIX` | `None` | Restrict Python module imports on this worker to module prefixes (e.g. `my_company.pipelines`). Repeatable. |
| `--log-level LEVEL` | `None` | Configure Python logging level (`DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL`) for the worker process. |
| `--log-format FMT` | `text` | Log output format (`text` or single-line `json`). |
| `--prometheus-address HOST:PORT` | `None` | Bind address for Temporal SDK Prometheus metrics (e.g. `0.0.0.0:9090`). |
| `--health-address HOST:PORT` | `None` | Bind address for lightweight HTTP `/healthz` and `/readyz` probes (default: `$GOOIGI_WORKER_HEALTH_ADDRESS`). |
| `--no-cwd-import` | `False` | Do not append the current working directory to `sys.path` (also controlled by `GOOIGI_NO_CWD_IMPORT=1`). |

### Examples

```bash
# Default workflow + activity worker with resource pool
gooigi worker \
  --task-queue default \
  --resource db=4 \
  --max-concurrent-activities 16 \
  --graceful-shutdown-seconds 60

# Dedicated GPU activity-only worker
gooigi worker \
  --task-queue gpu \
  --no-workflows \
  --max-concurrent-activities 1
```

## Web UI Server (`gooigi ui`)

Install the optional UI dependencies (`pip install "gooigi[ui]"` or `uv add "gooigi[ui]"`) and launch the stateless Web UI against any Temporal server:

```bash
gooigi ui [OPTIONS]
```

| Flag | Default | Description |
|---|---|---|
| `--host HOST` | `127.0.0.1` | Interface to bind the HTTP server to. |
| `--port PORT` | `8082` | HTTP port for the Web UI. |
| `--open` | `False` | Open the Web UI in your default browser on startup. |
| `--read-only` | `False` | Disable mutating UI endpoints (`trigger`, `cancel`, `rerun`, capacity edits) and `GET /api/tasks/inspect` with HTTP `403`. |
| `--allowed-modules PREFIX` | `None` | Restrict local Python imports in `/api/tasks/inspect`, `/api/runs/trigger`, and `/api/runs/rerun` to module prefixes (e.g. `my_company.pipelines`). Repeatable. |
| `--allowed-hosts HOST` | `None` | Allowed HTTP `Host` header values for DNS rebinding protection (defaults to loopback on loopback binds). Repeatable. |
| `--root-path PREFIX` | `""` | ASGI root path prefix when serving behind a reverse-proxy subpath (e.g. `/gooigi`). |
| `--unsafe-allow-all-modules` | `False` | Explicitly allow binding to a non-loopback interface without `--read-only` or `--allowed-modules` (unsafe without external auth). |
| `--no-cwd-import` | `False` | Do not append the current working directory to `sys.path` (also controlled by `GOOIGI_NO_CWD_IMPORT=1`). |

### Examples

```bash
# Local development
gooigi ui --target-host localhost:7233 --port 8082 --open

# Shared read-only dashboard behind an authenticating proxy
gooigi ui --host 0.0.0.0 --port 8082 --read-only

# Trigger-enabled UI locked to your pipeline package and hostname
gooigi ui --host 0.0.0.0 --port 8082 \
  --allowed-modules my_company.pipelines \
  --allowed-hosts gooigi.internal
```

## Scheduling a Task (`gooigi schedule`)

```bash
gooigi schedule MODULE:CLASS --schedule-id ID (--cron EXPR | --interval-seconds SEC) [OPTIONS]
```

| Flag | Default | Description |
|---|---|---|
| `--schedule-id ID` | — | Required unique Temporal Schedule ID. |
| `--cron EXPR` | `[]` | Cron expression (e.g. `0 6 * * *`). Repeatable. |
| `--interval-seconds SEC` | `None` | Recurring interval in seconds. |
| `--timezone IANA_TZ` | `None` | IANA timezone name for cron evaluation (e.g. `UTC`, `America/Los_Angeles`). |
| `--overlap-policy POLICY` | `SKIP` | Temporal overlap policy (`SKIP`, `BUFFER_ONE`, `BUFFER_ALL`, `CANCEL_OTHER`, `TERMINATE_OTHER`, `ALLOW_ALL`). |
| `--logical-date-param NAME` | `None` | Root task parameter name populated with each fire's `TemporalScheduledStartTime`. |
| `--logical-date-format FMT` | `date` | Format for `--logical-date-param` (`date` for `YYYY-MM-DD`, or `datetime` for ISO-8601). |
| `--workflow-id-prefix PREFIX` | `None` | Custom prefix for workflow IDs started by the schedule. |
| `--paused` | `False` | Create the schedule in a paused state. |
| `--param KEY=VALUE` | `[]` | Task parameter(s) parsed using dataclass field types. Repeatable. |

```bash
gooigi schedule my_company.pipelines:DailyRollup \
  --schedule-id daily-rollup-utc \
  --cron "0 6 * * *" \
  --logical-date-param date \
  --param date=2026-01-01 \
  --resource-manager-id resource-manager
```

To list, pause, unpause, trigger, or delete existing schedules, use [`gooigi schedules`](#managing-schedules-gooigi-schedules) or the **Schedules** tab in `gooigi ui`.

## Running a Date or Sub-Daily Backfill (`gooigi backfill`)

Every backfill runs inside a durable server-side `BackfillWorkflow` on Temporal so client disconnects or `Ctrl+C` never abort or corrupt in-flight partitions. By default the CLI follows the workflow until completion; pass `--detach` to exit immediately after starting it.

```bash
gooigi backfill MODULE:CLASS --date-param NAME --start ISO_DATE_OR_DT --end ISO_DATE_OR_DT [OPTIONS]
```

| Flag | Default | Description |
|---|---|---|
| `--date-param NAME` | — | Required name of the task's `date` or `datetime` parameter. |
| `--start ISO_DATE_OR_DT` | — | Required inclusive start (`YYYY-MM-DD` or ISO-8601 datetime). |
| `--end ISO_DATE_OR_DT` | — | Required inclusive end (`YYYY-MM-DD` or ISO-8601 datetime). |
| `--step-days N` | `1` | Days between backfill partitions (mutually exclusive with `--step-hours`/`--step-minutes`). |
| `--step-hours N` | `None` | Hours between partitions (enables sub-daily `datetime` partitions). |
| `--step-minutes N` | `None` | Minutes between partitions (enables sub-daily `datetime` partitions). |
| `--max-concurrency N` | `4` | Maximum concurrent child `DAGWorkflow` executions. |
| `--workflow-id ID` | `None` | Explicit workflow ID for the `BackfillWorkflow` execution. |
| `--detach` | `False` | Start the `BackfillWorkflow` and exit immediately without waiting. |
| `--force` | `False` | Bypass `is_complete()` pruning on each partition's root task. |
| `--force-upstream` | `False` | Bypass `is_complete()` pruning on each partition's root task and non-`ExternalTask` upstream tasks. |
| `--local` | `False` | Run against an ephemeral local Temporal server and embedded worker. |
| `--deduplicate` | `False` | Derive deterministic child workflow IDs (`ALLOW_DUPLICATE_FAILED_ONLY`). |
| `--param KEY=VALUE` | `[]` | Additional constant task parameters. Repeatable. |

```bash
# Daily local backfill
gooigi backfill examples.demo_pipeline:DailyReport --local \
  --date-param date --start 2026-01-01 --end 2026-01-07 \
  --max-concurrency 3 --param work_dir=/tmp/gooigi_backfill

# Hourly detached backfill on a remote cluster
gooigi backfill my_pkg.pipelines:HourlyIngest \
  --date-param hour --start 2026-01-01T00:00:00Z --end 2026-01-01T23:00:00Z \
  --step-hours 1 --max-concurrency 4 --detach
```

## Managing Backfills (`gooigi backfills`)

List, inspect progress/failures, and cancel running `BackfillWorkflow` executions:

```bash
gooigi backfills list [--status RUNNING|COMPLETED|FAILED] [--limit 25] [--json]
gooigi backfills inspect WORKFLOW_ID [--run-id ID] [--json]
gooigi backfills cancel WORKFLOW_ID [--run-id ID]
```

## Managing Runs (`gooigi runs`)

Inspect, cancel, and re-run `DAGWorkflow` executions without requiring `gooigi[ui]` or the `temporal` CLI:

```bash
gooigi runs list [--status RUNNING|COMPLETED|FAILED] [--limit 25] [--json]
gooigi runs inspect WORKFLOW_ID [--run-id ID] [--json]
gooigi runs cancel WORKFLOW_ID [--run-id ID]
gooigi runs rerun WORKFLOW_ID [--run-id ID] [--task-queue Q] [--max-attempts N] [--resource-manager-id ID] [--params JSON] [--force] [--force-upstream] [--json]
```

## Managing Schedules (`gooigi schedules`)

Manage Temporal Schedules directly from `gooigi`:

```bash
gooigi schedules list [--json]
gooigi schedules pause SCHEDULE_ID [--note TEXT]
gooigi schedules unpause SCHEDULE_ID [--note TEXT]
gooigi schedules trigger SCHEDULE_ID
gooigi schedules delete SCHEDULE_ID
```
