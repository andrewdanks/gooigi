# Production Deployment

This guide covers running Gooigi beyond `--local`: connecting to Temporal Cloud or self-hosted mTLS clusters, sizing worker pools, tuning `ResourceManagerWorkflow`, scheduling recurring pipelines and backfills, and securing the Web UI.

## 1. Connecting to Temporal (TLS, mTLS & Temporal Cloud)

Use `gooigi.connect_client()` in Python — or the shared connection flags on `gooigi`, `gooigi worker`, and `gooigi ui` — to connect to Temporal Cloud or a TLS/mTLS cluster.

=== "Temporal Cloud (API Key)"

    ```python
    import asyncio
    import os
    from gooigi import connect_client


    async def main() -> None:
        client = await connect_client(
            "my-ns.a1b2c.tmprl.cloud:7233",
            namespace="my-ns.a1b2c",
            api_key=os.environ["TEMPORAL_API_KEY"],  # Automatically enables TLS
        )
    ```

    Or via environment variables (`TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, `TEMPORAL_API_KEY`):

    ```bash
    export TEMPORAL_ADDRESS="my-ns.a1b2c.tmprl.cloud:7233"
    export TEMPORAL_NAMESPACE="my-ns.a1b2c"
    export TEMPORAL_API_KEY="..."

    gooigi worker --task-queue default --resource db=4
    ```

=== "Self-Hosted mTLS"

    ```python
    client = await connect_client(
        "temporal.internal:7233",
        namespace="analytics",
        tls_client_cert="/etc/certs/client.pem",
        tls_client_key="/etc/certs/client.key",
        tls_server_root_ca="/etc/certs/ca.pem",
    )
    ```

    ```bash
    gooigi worker \
      --target-host temporal.internal:7233 \
      --namespace analytics \
      --tls-cert /etc/certs/client.pem \
      --tls-key /etc/certs/client.key \
      --tls-ca /etc/certs/ca.pem
    ```

### Namespace Retention & State Storage

Gooigi stores no metadata database of its own: Temporal holds workflow state and execution history, while your `Target` storage (S3, GCS, shared POSIX, or database tables) is the permanent source of truth for task completeness. Configure your Temporal namespace's **retention period** (commonly 7–90 days) to match how far back you want completed and failed runs visible in `gooigi ui` and `temporal workflow list`.

## 2. Worker Pool Topology

Separate **orchestration + general I/O** from **specialized compute** (GPU, high-memory, or CPU-heavy tasks) using Temporal task queues:

1. **Default pool** (`--task-queue default`): Hosts `DAGWorkflow`, `ResourceManagerWorkflow`, and lightweight/I/O-bound activities.
2. **Specialized activity-only pools** (`--task-queue gpu --no-workflows`): Run on dedicated hardware with bounded activity concurrency and no workflow polling overhead.

```bash
# General workflow + activity workers (scale replicas horizontally)
gooigi worker \
  --task-queue default \
  --max-concurrent-activities 16 \
  --max-concurrent-workflow-tasks 32 \
  --graceful-shutdown-seconds 60 \
  --resource warehouse=6 \
  --resource gpu=4 \
  --lease-ttl-seconds 3600

# Dedicated GPU activity-only workers
gooigi worker \
  --task-queue gpu \
  --no-workflows \
  --max-concurrent-activities 1 \
  --graceful-shutdown-seconds 120
```

Tasks opt into the GPU pool declaratively:

```python
@dataclass(frozen=True)
class TrainModel(gooigi.Task):
    model_date: datetime.date
    config = gooigi.TaskConfig(
        task_queue="gpu",
        resources={"gpu": 1},
        max_attempts=2,
        timeout_seconds=7200,
        heartbeat_timeout_seconds=60,
    )
```

### Graceful Shutdown & Kubernetes

Set `--graceful-shutdown-seconds` (or `graceful_shutdown_timeout=timedelta(...)` in `create_worker()`) slightly below your container orchestrator's `terminationGracePeriodSeconds`. On `SIGTERM`, the worker stops polling new tasks and lets in-flight activities finish cleanly (or checkpoint via `set_checkpoint()`).

### Thread Pool vs. Process Scaling

- **I/O-bound tasks** (HTTP, SQL, S3/GCS, `async def` tasks) parallelize cleanly within a single worker process.
- **CPU-bound pure-Python tasks** share the GIL inside one process. Run multiple worker OS processes or container replicas with a low `--max-concurrent-activities` per process (e.g., `1`–`2`) instead of relying on threads.
- **Non-thread-safe or killable external tools** (`dbt`, `ffmpeg`, `spark-submit`) should be invoked via `subprocess.run(..., timeout=...)` inside `run()`.

!!! warning "Sync task retries after timeout can overlap"
    Python threads cannot be forcibly terminated (`SIGKILL`ed). If a synchronous `run()` blocks past `timeout_seconds` and has `max_attempts > 1`, Temporal can start the retry attempt in a second worker thread while the timed-out thread is still running—temporarily executing both attempts concurrently even if the task declares `resources={...}`. For tasks requiring strict mutual exclusion across retries, poll `self.is_cancelled()` inside long-running sync loops to exit cooperatively on cancellation, set explicit I/O timeouts inside `run()`, run external commands via `subprocess.run(..., timeout=...)`, or keep `max_attempts=1` for non-idempotent sync tasks.

### Exporting Metrics & Logging (Prometheus / OpenTelemetry)

From the CLI, pass `--prometheus-address` (or set `TEMPORAL_PROMETHEUS_ADDRESS`) and `--log-level` directly to `gooigi worker`:

```bash
gooigi worker --task-queue default --log-level INFO --prometheus-address 0.0.0.0:9090
```

In Python, pass `prometheus_bind_address` or a custom `temporalio.runtime.Runtime` to `connect_client()` (and custom tracing/logging hooks via `create_worker(..., interceptors=...)`):

```python
from temporalio.runtime import PrometheusConfig, Runtime, TelemetryConfig
from gooigi import connect_client, create_worker

runtime = Runtime(
    telemetry=TelemetryConfig(metrics=PrometheusConfig(bind_address="0.0.0.0:9090"))
)
client = await connect_client("temporal.internal:7233", runtime=runtime)
worker = create_worker(client, task_queue="default")
```

In addition to Temporal SDK's built-in worker metrics, Gooigi emits per-task-class metrics on the same meter:

| Metric | Type | Labels | Description |
|---|---|---|---|
| `gooigi_task_outcomes` | Counter | `task_class`, `status` | Terminal DAG task outcomes (`succeeded`, `failed`, `upstream_failed`, `already_done`), recorded replay-safely once per task per DAG run. |
| `gooigi_task_run_attempts` | Counter | `task_class`, `outcome` | Per-attempt `run()` activity executions (`succeeded`, `yielded`, `skipped`, `failed`, `cancelled`). |
| `gooigi_task_run_duration` | Histogram (`duration`) | `task_class`, `outcome` | Execution duration of each `run()` activity attempt. |

### Upgrading Workers & Replay Safety

Gooigi's `DAGWorkflow` and `ResourceManagerWorkflow` are tested against recorded Temporal event histories (`tests/test_replay.py`). When upgrading `gooigi` in production:

- **In-flight `DAGWorkflow` runs**: Check the release notes before rolling out a minor or major version. For patch releases, rolling worker restarts are replay-safe.
- **Long-lived `ResourceManagerWorkflow`**: Because `ResourceManagerWorkflow` rotates automatically via Continue-As-New, any state schema changes are backward-compatible with defaults on `ResourceState`. If you run multi-week DAGs, prefer Temporal Worker Versioning or drain active runs before major upgrades.

## 3. Shared Storage Targets

`LocalTarget` writes to the worker's local filesystem — only use it in production when mounted on a shared POSIX filesystem (EFS/NFS). Across distributed worker pools, use `FsspecTarget` (`gooigi[storage]`) or a custom `Target` subclass backed by S3, GCS, Azure Blob Storage, or your data warehouse.

For cascading target invalidation across any storage backend (S3, GCS, database tables, or custom `Target`s), declare version fields on your task dataclasses and include `self.fingerprint()` in the target path or table name.

## 4. Tuning `ResourceManagerWorkflow`

- **Syncing capacity on deploy**: Call `ensure_resource_manager(client, capacity=..., sync_capacity=True)` on startup so capacity changes in config apply to an already-running `ResourceManagerWorkflow` without manual UI edits.
- **Lease TTLs & automatic renewal**: Leases default to `lease_ttl_seconds=3600.0` and `DAGWorkflow` automatically renews them every `lease_renew_interval_seconds` (default `1200.0` — 20 minutes) while a task is actively running. When a `ResourceManagerWorkflow` is configured with a shorter `lease_ttl_seconds`, `DAGWorkflow` automatically clamps its renewal interval to `lease_ttl_seconds / 3` so active tasks don't lose leases from config drift. Waiting for a resource slot uses its own `resource_acquire_timeout_seconds` (default `86400` — 24 hours) so queued backfills don't hit `activity_timeout_seconds`. If a workflow is hard-terminated, expired leases are reaped automatically once their TTL elapses; cancelling a workflow while it is waiting to acquire a lease cancels the queued waiter immediately so capacity is not leaked.
- **Sharding hot pools**: A single `ResourceManagerWorkflow` handles tens of lease operations per second comfortably. If unrelated workloads contend heavily, give them separate `--resource-manager-id` workflows (for example `rm-warehouse` and `rm-ml`).

## 5. Recurring Schedules & Backfills

### Recurring Schedules (`schedule_task`)

Use Temporal Schedules instead of external cron daemons:

```python
import datetime
from gooigi import RunOptions, connect_client, schedule_task
from my_pipelines import DailyRollup

client = await connect_client()
await schedule_task(
    client,
    DailyRollup(date=datetime.date(2026, 1, 1)),  # Placeholder overridden per fire
    schedule_id="daily-rollup-la",
    cron_expressions=["0 6 * * *"],
    time_zone_name="America/Los_Angeles",
    logical_date_param="date",
    logical_date_format="date",  # or "datetime" for full ISO-8601 timestamp
    options=RunOptions(
        task_queue="default",
        resource_manager_id="resource-manager",
    ),
)
```

!!! note "Dynamic logical dates on scheduled fires"
    Pass `logical_date_param` (with `logical_date_format="date"` or `"datetime"`) so `DAGWorkflow` injects each fire's `TemporalScheduledStartTime` into the root task's parameter before running. Without `logical_date_param`, the task parameters serialized at schedule creation time are reused on every fire.

### Durable Backfills (`BackfillWorkflow`)

`run_backfill()` and `start_backfill_workflow()` (as well as `gooigi backfill`) run partition DAG batches inside a server-side `BackfillWorkflow` on Temporal:

- **Survives caller disconnects**: Exiting the caller or pressing `Ctrl+C` in the CLI detaches cleanly without cancelling active partitions.
- **Fault isolation**: Duplicate `task_id()` entries are deduplicated up front, and individual partition failures are collected in `BackfillStatus.results` so sibling partitions keep running.
- **Child visibility & cancellation**: Each child `DAGWorkflow` receives `memo` and `static_summary` for readable names in the UI. Cancelling the backfill propagates via `ParentClosePolicy.REQUEST_CANCEL`.

```python
import datetime
from gooigi import RunOptions, connect_client, run_backfill, start_backfill_workflow
from my_pipelines import DailyRollup

client = await connect_client()
opts = RunOptions(
    task_queue="default",
    resource_manager_id="resource-manager",
)
days = [datetime.date(2026, 1, 1) + datetime.timedelta(days=i) for i in range(14)]

# Follow until complete (disconnecting does not cancel the backfill)
summaries = await run_backfill(
    client,
    [DailyRollup(date=d) for d in days],
    options=opts,
    max_concurrency=4,
)
failed = [tid for tid, s in summaries.items() if s.has_failures()]

# Or fire-and-detach immediately, then monitor with `gooigi backfills inspect`
handle = await start_backfill_workflow(
    client,
    [DailyRollup(date=d) for d in days],
    options=opts,
    max_concurrency=4,
    workflow_id="backfill-jan-2026",
)
```

For hourly or sub-daily backfills from the CLI:

```bash
gooigi backfill my_pkg.pipelines:HourlyIngest \
  --date-param hour --start 2026-01-01T00:00:00Z --end 2026-01-01T23:00:00Z \
  --step-hours 1 --max-concurrency 4 --detach
gooigi backfills inspect backfill-jan-2026
gooigi backfills cancel backfill-jan-2026
```

### Lifecycle Hooks & Alerting

Gooigi supports two complementary alerting/hook patterns:

1. **Per-task hooks (`before_run`, `after_run`, `on_retry`, `on_failure`, `on_timeout`)**: Define sync or `async def` methods on a base `Task` subclass shared across your pipelines. Hooks run inside the Temporal Activity worker (never in Workflows), and exceptions raised inside hooks are logged and suppressed so a flaky webhook never masks a task failure or breaks retries. `on_retry(error)` fires on non-final retryable attempts, `on_failure(error)` fires **only on the final failed attempt** (retries exhausted or non-retryable error), and `on_timeout(error)` fires when `run()` exhausts `StartToClose` or `Heartbeat` timeouts (dispatched to any healthy worker). Call `self.execution_context()` inside any hook for `attempt`, `max_attempts`, `workflow_id`, and `task_queue`.
2. **DAG-level completion/failure alerts**: Wrap `run_task()` in your trigger/CI script using `extract_summary_from_error(err)` to post one summary alert per DAG run (or alert on the `gooigi_task_outcomes` Prometheus counter).

```python
import os
import urllib.request
import json
import gooigi


class AlertingTask(gooigi.Task):
    def on_failure(self, error: BaseException) -> None:
        webhook = os.environ.get("SLACK_WEBHOOK_URL")
        if not webhook:
            return
        payload = json.dumps(
            {"text": f":x: *{type(self).__name__}* failed: `{error}`"}
        ).encode()
        req = urllib.request.Request(
            webhook, data=payload, headers={"Content-Type": "application/json"}
        )
        with urllib.request.urlopen(req, timeout=5):
            pass
```

## 6. Securing the Web UI

The Gooigi Web UI is a stateless Starlette server that reads directly from Temporal. Both standalone `gooigi ui` and embedded `gooigi --local --ui` enforce the same non-loopback bind guard. Before binding to a non-localhost interface (`--host 0.0.0.0`), apply these controls:

1. **Put authentication in front of it**: The UI does not implement user login; deploy it behind an authenticating reverse proxy (OAuth2 Proxy, Tailscale, IAP, or internal VPN).
2. **Restrict local Python imports (`--allowed-modules`)**: `/api/tasks/inspect`, `/api/runs/trigger`, and `/api/runs/rerun` enforce `allowed_modules` so only approved package prefixes can be imported or re-run (when the UI server cannot import a remote worker's task module, `/api/runs/trigger` submits with `resolve_root_spec=True` so the worker hydrates `TaskConfig` and `param(significant=False)` metadata before running):
   ```bash
   gooigi ui \
     --host 0.0.0.0 --port 8082 \
     --allowed-modules my_company.pipelines \
     --allowed-hosts gooigi.internal
   ```
3. **Use `--read-only` for shared dashboards**: Disables all mutating `POST` endpoints (`trigger`, `cancel`, `rerun`, backfill cancel, schedule pause/unpause/trigger/delete, and resource capacity edits) **and** disables `GET /api/tasks/inspect` (no module imports) with `403 Forbidden`, and hides mutation controls in the UI:
   ```bash
   gooigi ui --host 0.0.0.0 --port 8082 --read-only --allowed-hosts gooigi.internal
   ```
4. **Health & readiness probes**: Use `GET /api/health` for liveness probes (returns `200` as long as the HTTP process is up) and `GET /api/ready` for Kubernetes readiness probes (verifies Temporal connectivity and returns `503` if Temporal is unreachable).
5. **Built-in CSRF, Host, and browser hardening**:
   - All mutating `POST` routes and `GET /api/tasks/inspect` require the `X-Gooigi-Request` custom header and reject cross-origin or `Origin: null` requests (requests with no `Origin` header, such as `curl`, are still permitted if they include `X-Gooigi-Request`).
   - `TrustedHostMiddleware` restricts allowed `Host` headers to loopback (`127.0.0.1`, `localhost`, `::1`) by default to block DNS rebinding attacks. Pass `--allowed-hosts` when serving via a hostname or reverse proxy (note: if your proxy rewrites `Host`, ensure it also forwards the matching `Origin` or configures the external host in `--allowed-hosts`).
   - Responses include `X-Frame-Options: DENY`, `X-Content-Type-Options: nosniff`, `Referrer-Policy: same-origin`, and a strict `Content-Security-Policy` (`script-src 'self'`, `frame-ancestors 'none'`).
   - Mutations verify Temporal `workflow_type` (`DAGWorkflow` for cancel/rerun; `ResourceManagerWorkflow` for capacity updates).
6. **History & pagination limits**: The runs list uses cursor pagination (`next_page_token`, up to 200 per request) with a "Load more runs" button in the sidebar. Event-history reconstruction is bounded (10,000 events) to keep memory and latency predictable; truncated snapshots are flagged in the UI response.

!!! warning "Non-loopback binds are refused without guards"
    Both `gooigi ui` and embedded `gooigi --local --ui` **refuse to start** on a non-loopback host unless you pass `--read-only`, `--allowed-modules`, or `--unsafe-allow-all-modules` (the last option logs a warning on startup and should only be used behind an authenticating proxy).

## 7. Production Checklist

- [ ] Workers connect over TLS/mTLS or Temporal Cloud API key (`connect_client()` / `--tls`).
- [ ] All shared targets use cloud/shared storage (`FsspecTarget` or custom `Target`), not local container disk.
- [ ] Tasks that can fail on bad input declare `non_retryable_error_types` in `TaskConfig`.
- [ ] Long-running tasks set explicit I/O timeouts and `heartbeat_timeout_seconds`, and use `set_checkpoint()` for idempotent resume.
- [ ] `ResourceManagerWorkflow` is initialized with `lease_ttl_seconds` (greater than `2 * lease_renew_interval_seconds`) and `sync_capacity=True`.
- [ ] Web UI is behind auth, passes `--allowed-hosts` when proxied, and runs with `--read-only` or `--allowed-modules`.
