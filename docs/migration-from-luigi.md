# Migrating from Classic Luigi

Temporal-Luigi preserves classic [Luigi](https://github.com/spotify/luigi)'s target-driven `requires()` / `output()` / `input()` / `run()` model while replacing the single-process `luigid` scheduler with [Temporal](https://github.com/temporalio/temporal)'s durable, horizontally scalable runtime.

Most pipeline code translates mechanically — user task modules still have **zero** `temporalio` imports.

## Side-by-Side Comparison

| Concept | Classic Luigi | Temporal-Luigi |
|---|---|---|
| Base class | `luigi.Task` | `LuigiTask` with `@dataclass(frozen=True)` |
| Parameters | `luigi.Parameter()`, `luigi.IntParameter()`, etc. | Standard typed dataclass fields (JSON-serializable) |
| Dependencies | `requires()` returning task / `list` / `dict` | Identical (`requires()`) |
| Targets | `output()` + `input()` + `complete()` | Identical (`output()` + `input()` + `complete()`) |
| Dynamic deps | `yield Task(...)` or `yield [...]` inside `run()` | Identical (`outputs = yield [...]`) |
| Logical resources | `resources = {"db": 1}` class attribute | `config = TaskConfig(resources={"db": 1})` |
| Retries & timeouts | `luigi.cfg` / `worker-retry-count` | `TaskConfig(max_attempts=..., timeout_seconds=...)` |
| Worker routing | Manual multi-scheduler or separate worker configs | `TaskConfig(task_queue="gpu")` + worker pools |
| Progress reporting | `set_status_message()`, `set_progress_percentage()` | Identical, plus `set_checkpoint()` / `get_last_checkpoint()` |
| Scheduler daemon | Single-process `luigid` | Temporal Server (horizontally scalable, durable) |
| Local execution | `luigi --module ... --local-scheduler` | `temporal-luigi module:Task --local` |
| Web UI | Built into `luigid` | Temporal Web UI + optional stateless `temporal-luigi[ui]` |

## Migrating a Task

### Before (Classic Luigi)

```python
import luigi


class ExtractRawData(luigi.Task):
    date = luigi.DateParameter()
    work_dir = luigi.Parameter()

    def output(self):
        return luigi.LocalTarget(f"{self.work_dir}/raw_{self.date.isoformat()}.txt")

    def run(self):
        with self.output().open("w") as f:
            f.write(f"raw-events-{self.date.isoformat()}\n")


class EnrichOrders(luigi.Task):
    date = luigi.DateParameter()
    work_dir = luigi.Parameter()
    resources = {"db": 1}

    def requires(self):
        return ExtractRawData(date=self.date, work_dir=self.work_dir)

    def output(self):
        return luigi.LocalTarget(f"{self.work_dir}/orders_{self.date.isoformat()}.txt")

    def run(self):
        with self.input().open("r") as src:
            raw = src.read()
        self.set_status_message("Enriching orders")
        self.set_progress_percentage(50.0)
        with self.output().open("w") as dst:
            dst.write(f"orders({raw.strip()})\n")
        self.set_progress_percentage(100.0)
```

### After (Temporal-Luigi)

```python
from dataclasses import dataclass
from temporal_luigi import LocalTarget, LuigiTask, TaskConfig


@dataclass(frozen=True)
class ExtractRawData(LuigiTask):
    date: str  # ISO date string (JSON-serializable)
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/raw_{self.date}.txt")

    def run(self) -> None:
        self.output().write_text(f"raw-events-{self.date}\n")


@dataclass(frozen=True)
class EnrichOrders(LuigiTask):
    date: str
    work_dir: str
    config = TaskConfig(
        resources={"db": 1},
        max_attempts=3,
        timeout_seconds=300,
    )

    def requires(self) -> LuigiTask:
        return ExtractRawData(date=self.date, work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/orders_{self.date}.txt")

    def run(self) -> None:
        raw = self.input().read_text()
        self.set_status_message("Enriching orders")
        self.set_progress_percentage(50.0)
        self.output().write_text(f"orders({raw.strip()})\n")
        self.set_progress_percentage(100.0)
```

### Key Code Changes

1. **Replace `luigi.*Parameter()` with frozen dataclass fields**: Decorate tasks with `@dataclass(frozen=True)` and inherit from `LuigiTask`. Because Temporal serializes task specs across the Workflow/Activity boundary as JSON, keep parameters JSON-serializable (`str`, `int`, `float`, `bool`, `list`, `dict`, `None`) — convert `luigi.DateParameter()` / `DateMinuteParameter()` fields to ISO strings (e.g., `date: str`).
2. **Move runtime policies into `TaskConfig`**: Replace class attributes like `resources = {...}` and global `luigi.cfg` retry/timeout settings with `config = TaskConfig(...)`.
3. **Prefer atomic target writes**: `LocalTarget.write_text()`, `write_json()`, and `temporary_path()` write to a sibling temp file and atomically `os.replace()`, preventing partial files on crash or retry.

## Moving from Single-Node to Distributed Workers

Classic Luigi pipelines often started on a single box using `LocalTarget` and `luigid`. Moving to distributed Temporal workers usually involves three steps:

### 1. Replace `LocalTarget` with Shared Storage Targets

On multi-host worker pools, tasks run on different machines, so `LocalTarget` only works if backed by a shared filesystem (NFS/EFS). For cloud object storage or databases, subclass `Target`:

```python
from dataclasses import dataclass
from temporal_luigi import Target


@dataclass(frozen=True)
class S3Target(Target):
    bucket: str
    key: str

    def exists(self) -> bool:
        # Check object existence (e.g., via boto3 head_object)
        ...
```

If you opt into cascading target versioning (`TaskConfig(version="...")`), also implement `version_matches(expected_version)` and `record_version(version)` on your custom `Target` (for example, using S3 object metadata or a sidecar object).

### 2. Run Workers & Resource Pools

Instead of running `luigid` and passing `--workers N` on each cron invocation, run long-lived Temporal workers scaled independently per queue:

```python
import asyncio
from temporalio.client import Client
from temporal_luigi import create_worker, ensure_resource_manager


async def main() -> None:
    client = await Client.connect("localhost:7233")

    # Configure global logical resource capacities once (idempotent)
    await ensure_resource_manager(client, capacity={"db": 2, "gpu": 4})

    # Default worker hosting workflows + general activities
    default_worker = create_worker(client, task_queue="default")

    # Optional specialized activity-only pool (e.g., GPU nodes)
    gpu_worker = create_worker(client, task_queue="gpu", include_workflows=False)

    await asyncio.gather(default_worker.run(), gpu_worker.run())


asyncio.run(main())
```

Tasks route to specialized pools by setting `config = TaskConfig(task_queue="gpu")`.

### 3. Trigger Pipelines Without `luigid`

Trigger DAGs programmatically with `run_task()`, via the CLI (`temporal-luigi module:Task --target-host localhost:7233 ...`), or on a recurring cadence using Temporal Schedules targeting `LuigiDAGWorkflow`.

## Production Pain Points Solved Along the Way

- **No central scheduler bottleneck or state loss**: Temporal persists workflow state durably. Orchestrator or worker crashes replay cleanly without restarting already-completed upstream tasks.
- **Mid-task checkpoint & resume**: Replace brittle custom state files with `set_checkpoint()` and `get_last_checkpoint()` so long-running batch tasks survive spot preemption or worker restarts.
- **Automatic downstream invalidation**: Stop manually deleting stale files across downstream tasks when logic or schemas change — bump `TaskConfig(version="2")` on the upstream task and let Merkle-hashed versioning recompute only affected branches.
- **Stateless observability**: Inspect live DAG status, progress bars, resource waiters, and full Python tracebacks in the Temporal Web UI or the optional `temporal-luigi[ui]` web server with no separate database.

## Common Luigi Patterns & Current Gaps

Temporal-Luigi is intentionally compact. Here is how to handle classic Luigi conveniences that are not bundled directly:

- **`ExternalTask`**: Define a `LuigiTask` with `output()` pointing to the external asset and a `run()` that raises a descriptive error if the external data is missing:
  ```python
  @dataclass(frozen=True)
  class ExternalUpstreamFile(LuigiTask):
      path: str

      def output(self) -> LocalTarget:
          return LocalTarget(self.path)

      def run(self) -> None:
          raise FileNotFoundError(f"Expected external target is missing: {self.path}")
  ```
- **`WrapperTask`**: Define a `LuigiTask` that returns its children from `requires()`, leaves `output()` as `None`, and keeps `run()` as a no-op (or overrides `complete()` to check that all upstream tasks are complete).
- **`RangeDaily` / backfill wrappers**: Trigger a Temporal Schedule per cadence, or run a parent task whose `requires()` returns the desired date range of tasks.
- **`significant=False` parameters**: Not currently supported; all dataclass fields (other than `config`) participate in `task_id()`.
- **Post-`run()` `complete()` verification**: Not re-checked automatically after `run()` returns; ensure `run()` writes targets atomically or raises on failure.
- **Scale & execution caveats**: See [Architecture](architecture.md) for details on single-DAG event history limits (~1,500–2,500 tasks), single-DAG vs. cross-DAG deduplication, and thread-based (`asyncio.to_thread`) activity execution.
