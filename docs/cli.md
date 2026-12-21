# CLI Reference

Gooigi provides five entry points via the `gooigi` console script (or `python -m gooigi`):

- `gooigi MODULE:CLASS` (or `gooigi run MODULE:CLASS`) — execute a task DAG locally or against a Temporal server.
- `gooigi worker` — run a long-lived Temporal worker process for a task queue.
- `gooigi ui` — launch the stateless Web UI server (`gooigi[ui]`).
- `gooigi schedule MODULE:CLASS` — create a Temporal Schedule for a recurring task.
- `gooigi backfill MODULE:CLASS` — run a bounded-concurrency date-range backfill.

## Shared Connection Flags

All five commands accept the same Temporal connection flags (with environment variable fallbacks):

| Flag | Env Var Fallback | Default | Description |
|---|---|---|---|
| `--target-host HOST` | `TEMPORAL_ADDRESS` | `localhost:7233` | Temporal frontend address. |
| `--namespace NS` | `TEMPORAL_NAMESPACE` | `default` | Temporal namespace. |
| `--tls` | `TEMPORAL_TLS` | `False` | Enable TLS when connecting to Temporal (`1`/`true`/`yes`, or auto-enabled with `--api-key`). |
| `--api-key TOKEN` | `TEMPORAL_API_KEY` | `None` | Temporal Cloud API key (implicitly enables TLS). |
| `--tls-cert PATH` | `TEMPORAL_TLS_CERT` | `None` | Client TLS certificate PEM file (mTLS). |
| `--tls-key PATH` | `TEMPORAL_TLS_KEY` | `None` | Client TLS private key PEM file (mTLS). |
| `--tls-ca PATH` | `TEMPORAL_TLS_CA` | `None` | Custom root CA certificate PEM file. |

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
| `--task-queue QUEUE` | `default` | Temporal task queue. |
| `--resource NAME=CAPACITY` | `[]` | Configure global logical resource capacity (non-negative integer). Repeatable. |
| `--resource-manager-id ID` | `None` | Workflow ID for `ResourceManagerWorkflow` (defaults to `resource-manager` when `--resource` is passed; pass explicitly to attach to an existing resource manager without modifying its capacities). |
| `--deduplicate` | `False` | Derive a deterministic workflow ID from task identity and attach to any already-running execution (`USE_EXISTING`). |
| `--max-attempts N` | `1` | Default maximum attempts for task `run()` activities. |
| `--timeout-seconds SEC` | `3600` | Default start-to-close timeout in seconds for task `run()` activities. |
| `--no-fail-on-error` | `False` | Complete the Temporal workflow even if tasks fail (returns summary instead of failing the workflow). |

### Exit Codes

- `0`: All scheduled tasks succeeded or were already complete.
- `1`: One or more tasks failed or were blocked by an upstream failure (the ASCII summary is printed to stdout).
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
| `--prometheus-address HOST:PORT` | `None` | Bind address for Temporal SDK Prometheus metrics (e.g. `0.0.0.0:9090`). |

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
| `--allowed-modules PREFIX` | `None` | Restrict local Python imports in `/api/tasks/inspect`, `/api/runs/trigger`, and `/api/runs/*/rerun` to module prefixes (e.g. `my_company.pipelines`). Repeatable. |
| `--allowed-hosts HOST` | `None` | Allowed HTTP `Host` header values for DNS rebinding protection (defaults to loopback on loopback binds). Repeatable. |
| `--unsafe-allow-all-modules` | `False` | Explicitly allow binding to a non-loopback interface without `--read-only` or `--allowed-modules` (unsafe without external auth). |

### Examples

```bash
# Local development
gooigi ui --target-host localhost:7233 --port 8082 --open

# Shared read-only dashboard behind an authenticating proxy
gooigi ui --host 0.0.0.0 --port 8082 --read-only

# Trigger-enabled UI locked to your pipeline package
gooigi ui --host 0.0.0.0 --port 8082 --allowed-modules my_company.pipelines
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

To list, pause, trigger, or delete existing schedules, use the Temporal CLI (`temporal schedule list`, `temporal schedule toggle --schedule-id ...`, `temporal schedule delete --schedule-id ...`).

## Running a Date Backfill (`gooigi backfill`)

```bash
gooigi backfill MODULE:CLASS --date-param NAME --start YYYY-MM-DD --end YYYY-MM-DD [OPTIONS]
```

| Flag | Default | Description |
|---|---|---|
| `--date-param NAME` | — | Required name of the task's date parameter. |
| `--start YYYY-MM-DD` | — | Required inclusive start date. |
| `--end YYYY-MM-DD` | — | Required inclusive end date. |
| `--step-days N` | `1` | Number of days between partitions. |
| `--max-concurrency N` | `4` | Maximum concurrent DAG workflows. |
| `--local` | `False` | Run against an ephemeral local Temporal server and embedded worker. |
| `--deduplicate` | `False` | Use deterministic workflow IDs and attach to already-running executions. |
| `--param KEY=VALUE` | `[]` | Additional constant task parameters. Repeatable. |

```bash
gooigi backfill examples.demo_pipeline:DailyReport --local \
  --date-param date --start 2026-01-01 --end 2026-01-07 \
  --max-concurrency 3 --param work_dir=/tmp/gooigi_backfill
```
