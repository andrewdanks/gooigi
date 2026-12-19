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

## 3. Shared Storage Targets

`LocalTarget` writes to the worker's local filesystem — only use it in production when mounted on a shared POSIX filesystem (EFS/NFS). Across distributed worker pools, use `FsspecTarget` (`gooigi[storage]`) or a custom `Target` subclass backed by S3, GCS, Azure Blob Storage, or your data warehouse.

If you use cascading versioning (`TaskConfig(version=...)`) with a custom `Target`, implement `version_matches(expected_version)` and `record_version(version)` (for example, writing an object metadata tag or a small `.gooigi-meta.json` sidecar).

## 4. Tuning `ResourceManagerWorkflow`

- **Syncing capacity on deploy**: Call `ensure_resource_manager(client, capacity=..., sync_capacity=True)` on startup so capacity changes in config apply to an already-running `ResourceManagerWorkflow` without manual UI edits.
- **Lease TTLs & automatic renewal**: Leases default to `lease_ttl_seconds=3600.0` and `DAGWorkflow` automatically sends `renew` signals every `lease_renew_interval_seconds` (default `1200.0` — 20 minutes) while a task is actively running. If a workflow is hard-terminated, expired leases are reaped automatically once their TTL elapses.
- **Sharding hot pools**: A single `ResourceManagerWorkflow` handles tens of lease operations per second comfortably. If unrelated workloads contend heavily, give them separate `--resource-manager-id` workflows (for example `rm-warehouse` and `rm-ml`).

## 5. Recurring Schedules & Backfills

### Recurring Schedules (`schedule_task`)

Use Temporal Schedules instead of external cron daemons:

```python
from gooigi import connect_client, schedule_task
from my_pipelines import RefreshWarehouse

client = await connect_client()
await schedule_task(
    client,
    RefreshWarehouse(lookback_hours=24),
    schedule_id="daily-warehouse-refresh-utc",
    cron_expressions=["0 6 * * *"],
    task_queue="default",
    resource_manager_id="resource-manager",
)
```

!!! note "Static schedule parameters"
    `schedule_task()` serializes the task's parameters when the schedule is created. For recurring pipelines, use a task that resolves its date/window at runtime (or computes a rolling lookback) rather than hardcoding a single date partition.

### Bounded-Concurrency Backfills (`run_backfill`)

Run a range of date partitions with bounded workflow concurrency:

```python
import datetime
from gooigi import connect_client, run_backfill
from my_pipelines import DailyRollup

client = await connect_client()
days = [datetime.date(2026, 1, 1) + datetime.timedelta(days=i) for i in range(14)]
summaries = await run_backfill(
    client,
    [DailyRollup(date=d) for d in days],
    max_concurrency=4,
    task_queue="default",
    resource_manager_id="resource-manager",
)
failed = [tid for tid, s in summaries.items() if s.has_failures()]
```

## 6. Securing the Web UI (`gooigi[ui]`)

The Gooigi Web UI is a stateless Starlette server that reads directly from Temporal. Before binding it to a non-localhost interface (`--host 0.0.0.0`), apply these controls:

1. **Put authentication in front of it**: The UI does not implement user login; deploy it behind an authenticating reverse proxy (OAuth2 Proxy, Tailscale, IAP, or internal VPN).
2. **Restrict local Python imports (`--allowed-modules`)**: `/api/tasks/inspect` and `/api/runs/trigger` import `module:Class` to inspect dataclass fields and decode typed parameters. Always lock this down to your pipeline packages:
   ```bash
   gooigi ui \
     --host 0.0.0.0 --port 8082 \
     --allowed-modules my_company.pipelines
   ```
3. **Use `--read-only` for shared dashboards**: Disables all mutating endpoints (`POST` trigger, cancel, rerun, and resource capacity edits) with `403 Forbidden` and hides mutation controls in the UI:
   ```bash
   gooigi ui --host 0.0.0.0 --port 8082 --read-only
   ```
4. **Built-in CSRF protection**: All mutating `POST` routes verify that the request `Origin` header matches the `Host` header, rejecting cross-origin browser requests with `403 Forbidden`.

!!! warning "Startup warning on unrestricted non-localhost binds"
    If you bind `gooigi ui` to a non-loopback address without `--read-only` and without `--allowed-modules`, Gooigi logs a security warning on startup.

## 7. Production Checklist

- [ ] Workers connect over TLS/mTLS or Temporal Cloud API key (`connect_client()` / `--tls`).
- [ ] All shared targets use cloud/shared storage (`FsspecTarget` or custom `Target`), not local container disk.
- [ ] Tasks that can fail on bad input declare `non_retryable_error_types` in `TaskConfig`.
- [ ] Long-running tasks set explicit I/O timeouts and `heartbeat_timeout_seconds`, and use `set_checkpoint()` for idempotent resume.
- [ ] `ResourceManagerWorkflow` is initialized with `lease_ttl_seconds` and `sync_capacity=True`.
- [ ] Web UI is behind auth and runs with `--read-only` or `--allowed-modules`.
