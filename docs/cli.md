# CLI Reference

Gooigi provides three entry points via the `gooigi` console script (or `python -m gooigi`):

- `gooigi MODULE:CLASS` — execute a task DAG locally or against a Temporal server.
- `gooigi worker` — run a long-lived Temporal worker process for a task queue.
- `gooigi ui` — launch the stateless Web UI server (`gooigi[ui]`).

## Shared Connection Flags

All three commands accept the same Temporal connection flags (with environment variable fallbacks):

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
| `--param KEY=VALUE` | `[]` | Task parameter (JSON-parsed if valid JSON, otherwise kept as a string, then decoded against the task's type annotations). Repeatable. |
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
| `--resource-manager-id ID` | `resource-manager` | Workflow ID for `ResourceManagerWorkflow`. |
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
