# Getting Started

This guide walks through installing Gooigi, defining typed tasks, running pipelines locally without external infrastructure, and using core features like `ExternalTask`, `WrapperTask`, `FsspecTarget`, dynamic `yield`, heartbeat checkpoints, and cascading versioning.

## Installation

Gooigi requires **Python 3.12+**.

=== "uv"

    ```bash
    uv add gooigi

    # Optional: stateless Web UI
    uv add "gooigi[ui]"

    # Optional: S3 / GCS / Azure / HDFS via fsspec
    uv add "gooigi[storage]"
    ```

=== "pip"

    ```bash
    pip install gooigi

    # Optional extras
    pip install "gooigi[ui]"
    pip install "gooigi[storage]"
    ```

## 1. Define Your First Pipeline

Every task is a frozen Python dataclass inheriting from `gooigi.Task`. User task modules never import `temporalio`.

Standard typed fields (`str`, `int`, `float`, `bool`, `date`, `datetime`, `timedelta`, `Path`, `UUID`, `Decimal`, `Enum`, `Literal`, `list`/`tuple`/`dict`, `T | None`, and nested dataclasses) are automatically encoded to canonical JSON across Temporal, the CLI, and the Web UI.

!!! note "Parameter canonicalization notes"
    - Timezone-aware `datetime` values are normalized to UTC before hashing, whereas naive `datetime` values keep no offset — prefer consistently timezone-aware UTC datetimes for deterministic `task_id()` deduplication.
    - For CLI `--param` parsing on union fields (e.g. `int | str` vs. `str | int`), Gooigi tries union branches in declaration order. Put `str` first if numeric-looking values should stay strings.

```python
# pipeline.py
from dataclasses import dataclass
import datetime
import gooigi


@dataclass(frozen=True)
class ExtractEvents(gooigi.Task):
    date: datetime.date
    work_dir: str

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(
            f"{self.work_dir}/events_{self.date.isoformat()}.json"
        )

    def run(self) -> None:
        # write_json writes to a sibling temp file and atomically os.replace()s
        self.output().write_json(
            {"date": self.date.isoformat(), "events": ["signup", "purchase", "logout"]}
        )


@dataclass(frozen=True)
class CountEvents(gooigi.Task):
    date: datetime.date
    work_dir: str

    def requires(self) -> gooigi.Task:
        return ExtractEvents(date=self.date, work_dir=self.work_dir)

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(
            f"{self.work_dir}/counts_{self.date.isoformat()}.json"
        )

    def run(self) -> None:
        raw = self.input().read_json()
        self.output().write_json({"date": raw["date"], "count": len(raw["events"])})
```

### Run It Locally

Run from the CLI with `--local` (spins up an ephemeral Temporal dev server and embedded worker automatically):

```bash
gooigi pipeline:CountEvents --local \
  --param date=2026-01-15 \
  --param work_dir=/tmp/gooigi_quickstart
```

Add `--ui` to keep the interactive Web UI open on port `8082` (`127.0.0.1:8082`) so you can inspect the DAG, parameters, and timings:

```bash
gooigi pipeline:CountEvents --local --ui \
  --param date=2026-01-15 \
  --param work_dir=/tmp/gooigi_quickstart
```

### Run Against a Persistent Local Temporal Server

When iterating across multiple runs (or testing workers and the Web UI separately), run Temporal's dev server in one terminal, a Gooigi worker in a second, and the UI in a third:

```bash
# Terminal 1: local Temporal server (gRPC on :7233, Temporal UI on :8233)
temporal server start-dev

# Terminal 2: Gooigi worker
gooigi worker --task-queue default --resource db=2

# Terminal 3: Gooigi Web UI (http://127.0.0.1:8082)
gooigi ui --open
```

Or run programmatically in Python — either in-process with zero Temporal startup overhead via `gooigi.run_local()` (ideal for unit tests and notebooks), or against Temporal's local dev server for integration tests:

```python
import datetime
import gooigi
from pipeline import CountEvents

# Fast in-process execution (no Temporal server required — great for pytest!)
summary = gooigi.run_local(
    CountEvents(date=datetime.date(2026, 1, 15), work_dir="/tmp/gooigi_quickstart")
)
print(summary.format())
```

```python
import asyncio
import datetime
from temporalio.testing import WorkflowEnvironment
from gooigi import create_worker, run_task
from pipeline import CountEvents


async def main() -> None:
    async with (
        await WorkflowEnvironment.start_local() as env,
        create_worker(env.client, task_queue="default"),
    ):
        summary = await run_task(
            env.client,
            CountEvents(
                date=datetime.date(2026, 1, 15), work_dir="/tmp/gooigi_quickstart"
            ),
        )
        print(summary.format())


asyncio.run(main())
```

## 2. Task Identity & `param(significant=False)`

By default, every dataclass field participates in `TaskSpec.task_id()`. If a task accepts a runtime tuning knob (such as batch size, log verbosity, or thread count) that does **not** change what output artifact the task produces, mark it with `gooigi.param(significant=False)`:

```python
from dataclasses import dataclass
import datetime
import gooigi


@dataclass(frozen=True)
class ExportPartition(gooigi.Task):
    date: datetime.date
    batch_size: int = gooigi.param(default=1000, significant=False)

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"/tmp/export_{self.date.isoformat()}.jsonl")

    def run(self) -> None: ...
```

`ExportPartition(date=..., batch_size=500)` and `ExportPartition(date=..., batch_size=5000)` share the same `task_id()` and deduplicate within a DAG, while each instance still receives its configured `batch_size` inside `run()`.

## 3. `ExternalTask`, `WrapperTask`, and Cloud Storage (`FsspecTarget`)

### Waiting on External Data

Use `gooigi.ExternalTask` for upstream files or tables produced outside Gooigi. It checks `output().exists()` and fails with a clear message if the data has not arrived:

```python
@dataclass(frozen=True)
class RawUpstreamDrop(gooigi.ExternalTask):
    path: str

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(self.path)
```

### Grouping Tasks

Use `gooigi.WrapperTask` when a root task produces no output of its own and is complete once all `requires()` tasks are complete:

```python
@dataclass(frozen=True)
class AllRegions(gooigi.WrapperTask):
    date: datetime.date
    work_dir: str

    def requires(self) -> list[gooigi.Task]:
        return [
            CountEvents(date=self.date, work_dir=f"{self.work_dir}/{region}")
            for region in ("us", "eu", "ap")
        ]
```

### Cloud Targets

Install `gooigi[storage]` (plus the backend driver such as `s3fs`, `gcsfs`, or `adlfs`) to read and write cloud object stores with the same `Target` API as `LocalTarget`:

```python
@dataclass(frozen=True)
class PublishMetrics(gooigi.Task):
    bucket_prefix: str
    date: datetime.date

    def output(self) -> gooigi.FsspecTarget:
        return gooigi.FsspecTarget(
            f"{self.bucket_prefix}/metrics/{self.date.isoformat()}.json"
        )

    def run(self) -> None:
        self.output().write_json({"date": self.date.isoformat(), "status": "ok"})
```

Pass any `fsspec` URI (for example `s3://...`, `gs://...`, `az://...`, or `memory://...` in tests) plus optional `storage_options={...}` for credentials or endpoint overrides.

## 4. Dynamic `yield` Dependencies & `async def` Tasks

When dependencies are only known after inspecting data at runtime, make `run()` a sync or `async def` generator and `yield` a `Task` or `list[Task]`.

Yielding unmet tasks releases both the worker activity slot and any held resource leases (`PENDING_DYNAMIC`) while the yielded tasks run, then resumes `run()` with the resolved `Target` objects:

```python
import asyncio
from dataclasses import dataclass
import gooigi


@dataclass(frozen=True)
class ProcessShard(gooigi.Task):
    shard: str
    work_dir: str

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"{self.work_dir}/shard_{self.shard}.txt")

    async def run(self) -> None:
        await asyncio.to_thread(self.output().write_text, f"ok:{self.shard}\n")


@dataclass(frozen=True)
class DynamicRollup(gooigi.Task):
    work_dir: str

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"{self.work_dir}/rollup.txt")

    async def run(self) -> gooigi.AsyncYields[list[gooigi.LocalTarget]]:
        outputs = yield [
            ProcessShard(shard=s, work_dir=self.work_dir)
            for s in ("us-east", "eu-west", "ap-south")
        ]
        parts = [await asyncio.to_thread(t.read_text) for t in outputs]
        await asyncio.to_thread(self.output().write_text, "".join(parts))
```

!!! tip "Return-type aliases for dynamic `run()`"
    Gooigi exports shorthand aliases for generator `run()` methods: use `gooigi.TaskRun` / `gooigi.AsyncTaskRun` for zero-bracket annotations (matching `self.input() -> Any`), or `gooigi.Yields[T]` / `gooigi.AsyncYields[T]` when you want strict typing on the targets returned by `yield`.

!!! tip "Blocking I/O inside `async def run()`"
    `LocalTarget` and `FsspecTarget` perform synchronous I/O. Prefer a regular `def run()` for blocking file, database, or CPU work (Gooigi executes sync tasks in a worker thread pool so heartbeats stay responsive), or wrap blocking target calls with `await asyncio.to_thread(...)` when writing `async def run()`.

!!! note "Code before `yield` re-executes on resume"
    Because yielding unmet tasks releases the worker activity slot, `run()` starts again from the top once those dependencies finish (matching classic Luigi), with previously completed `yield`s resolving immediately. Keep pre-`yield` setup fast and idempotent, or cache expensive intermediate state with `self.set_checkpoint()` / `self.get_last_checkpoint()`.

`requires()` (paired with `await self.ainput()`), `complete()`, and custom `Target` methods also accept `async def`.

## 5. Retries, Target Verification & Heartbeat Checkpoints

Configure per-task execution policy via `TaskConfig`. Leave `config = gooigi.TaskConfig(...)` unannotated for class-level config so dataclass field ordering is unaffected (or declare `config: gooigi.TaskConfig = field(default_factory=...)` after required fields if you need per-instance config overrides):

```python
@dataclass(frozen=True)
class ResumableBatchJob(gooigi.Task):
    total_items: int
    work_dir: str
    config = gooigi.TaskConfig(
        max_attempts=3,
        retry_initial_interval_seconds=1.0,
        non_retryable_error_types=["ValueError"],  # Fail fast on bad input
        heartbeat_timeout_seconds=15,
        verify_complete=True,  # Default: fails fast if run() forgets to write output()
    )

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"{self.work_dir}/batch.json")

    def run(self) -> None:
        # Restored from Temporal Activity Heartbeat details on retry
        done: list[int] = list(self.get_last_checkpoint(default=[]))
        for idx in range(len(done), self.total_items):
            done.append(idx)
            self.set_status_message(f"Processed {len(done)}/{self.total_items}")
            self.set_progress_percentage((len(done) / self.total_items) * 100.0)
            self.set_checkpoint(list(done))
        self.output().write_json({"processed": done})
```

!!! warning "Heartbeat checkpoints are best-effort bookmarks"
    Temporal SDK Core throttles heartbeats asynchronously (up to `min(heartbeat_timeout * 0.8, 60s)`). Treat `set_checkpoint()` as an at-least-once cursor for **idempotent** batch work with small payloads (an offset or page token), not a transactional commit log.

## 6. Target Versioning

To invalidate downstream targets whenever an upstream parameter or version field changes, declare version fields as ordinary dataclass parameters and embed `self.fingerprint()` in `output()`.

`self.fingerprint()` returns a deterministic 12-character SHA-256 hex digest covering the task's own `task_id()` and its static `requires()` subgraph. Bumping an upstream field automatically changes every affected downstream target path — even across intermediate tasks — while untouched branches stay `ALREADY_DONE` and prior outputs remain intact without sidecar files:

```python
@dataclass(frozen=True)
class ExtractUsers(gooigi.Task):
    work_dir: str
    schema_version: str = "2"

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"{self.work_dir}/users_{self.fingerprint()}.json")

    def run(self) -> None:
        self.output().write_json({"schema": self.schema_version})


@dataclass(frozen=True)
class BuildReport(gooigi.Task):
    work_dir: str
    users_version: str = "2"

    def requires(self) -> gooigi.Task:
        return ExtractUsers(work_dir=self.work_dir, schema_version=self.users_version)

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"{self.work_dir}/report_{self.fingerprint()}.json")

    def run(self) -> None:
        users = self.input().read_json()
        self.output().write_json({"report_from": users["schema"]})
```

## 7. Global Logical Resources

Limit concurrency against shared external systems (databases, GPUs, rate-limited APIs) across all DAG runs:

```python
@dataclass(frozen=True)
class WarehouseQuery(gooigi.Task):
    query_id: int
    config = gooigi.TaskConfig(resources={"warehouse": 1})

    def run(self) -> None: ...
```

Start or sync the `ResourceManagerWorkflow` once with `ensure_resource_manager(client, capacity={"warehouse": 4}, sync_capacity=True)` (or pass `--resource warehouse=4` to `gooigi worker`), then pass `options=gooigi.RunOptions(resource_manager_id=gooigi.DEFAULT_RESOURCE_MANAGER_ID)` to `run_task()`.

## 8. Lifecycle Hooks, Execution Context & Force Re-runs

Override optional `before_run()`, `after_run()`, `on_retry(error)`, or `on_failure(error)` methods (sync or `async def`) on any `Task` to log audit events or send Slack/webhook alerts. Hooks execute inside the Temporal Activity worker (and `gooigi.run_local()`), and errors raised by hooks are logged and suppressed so alerting glitches never mask task outcomes or retry semantics:

- `on_retry(error)` fires on **non-final retryable attempts** so transient glitches can be logged without paging on-call.
- `on_failure(error)` fires **only on the final failed attempt** (retries exhausted or non-retryable error).
- Call `self.execution_context()` inside `run()` or any hook to read `attempt`, `max_attempts`, `is_final_attempt`, `wave`, `workflow_id`, and `task_queue` without importing `temporalio`.

```python
@dataclass(frozen=True)
class ExtractOrders(gooigi.Task):
    date: datetime.date
    config = gooigi.TaskConfig(max_attempts=3)

    def before_run(self) -> None:
        ctx = self.execution_context()
        print(f"Starting extract for {self.date} (attempt {ctx.attempt if ctx else 1})")

    def after_run(self) -> None:
        print(f"Completed extract for {self.date}")

    def on_retry(self, error: BaseException) -> None:
        ctx = self.execution_context()
        print(
            f"Retrying ExtractOrders({self.date}) after attempt {ctx.attempt if ctx else '?'}: {error}"
        )

    def on_failure(self, error: BaseException) -> None:
        # Fired only when retries are exhausted or the error is non-retryable
        print(f"ALERT: ExtractOrders({self.date}) failed permanently: {error}")

    def run(self) -> None: ...
```

To bypass `complete()` pruning and force a re-run even when output targets already exist:

- Pass `--force` (or `RunOptions(force=True)`) to re-run **only the root task** while still pruning completed upstream tasks.
- Pass `--force-upstream` (or `RunOptions(force_upstream=True)`) to re-run the root task **and all non-`ExternalTask` upstream tasks** (`ExternalTask` outputs are never force-executed).
