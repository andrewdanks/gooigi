# Migrating from Classic Luigi

Gooigi preserves classic [Luigi](https://github.com/spotify/luigi)'s target-driven `requires()` / `output()` / `input()` / `run()` model while replacing the single-process `luigid` scheduler with [Temporal](https://github.com/temporalio/temporal)'s durable, horizontally scalable runtime.

Most pipeline code translates mechanically — user task modules still have **zero** `temporalio` imports.

## Side-by-Side Comparison

| Concept | Classic Luigi | Gooigi |
|---|---|---|
| Base class | `luigi.Task` | `gooigi.Task` with `@dataclass(frozen=True)` |
| Parameters | `luigi.Parameter()`, `luigi.IntParameter()`, etc. | Standard typed dataclass fields (`str`, `int`, `date`, `datetime`, `timedelta`, `Enum`, `Path`, nested `@dataclass`, etc.) |
| Dependencies | `requires()` returning task / `list` / `dict` | Identical (`requires()`) |
| Targets | `output()` + `input()` + `complete()` | Identical (`output()` + `input()` + `complete()`) |
| Dynamic deps | `yield Task(...)` or `yield [...]` inside `run()` | Identical (`outputs = yield [...]`) |
| Logical resources | `resources = {"db": 1}` class attribute | `config = TaskConfig(resources={"db": 1})` |
| Retries & timeouts | `luigi.cfg` / `worker-retry-count` | `TaskConfig(max_attempts=..., timeout_seconds=...)` |
| Worker routing | Manual multi-scheduler or separate worker configs | `TaskConfig(task_queue="gpu")` + worker pools |
| Task execution model | Ephemeral forked OS processes (`--workers N` on one host) | Long-lived distributed worker processes running tasks in threads (`asyncio.to_thread`) |
| Progress reporting | `set_status_message()`, `set_progress_percentage()` | Identical, plus `set_checkpoint()` / `get_last_checkpoint()` |
| Scheduler daemon | Single-process `luigid` | Temporal Server (horizontally scalable, durable) |
| Local execution | `luigi --module ... --local-scheduler` | `gooigi module:Task --local` |
| Web UI | Built into `luigid` | Temporal Web UI + optional stateless `gooigi[ui]` |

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

### After (Gooigi)

```python
from dataclasses import dataclass
import datetime
import gooigi


@dataclass(frozen=True)
class ExtractRawData(gooigi.Task):
    date: datetime.date
    work_dir: str

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"{self.work_dir}/raw_{self.date.isoformat()}.txt")

    def run(self) -> None:
        self.output().write_text(f"raw-events-{self.date.isoformat()}\n")


@dataclass(frozen=True)
class EnrichOrders(gooigi.Task):
    date: datetime.date
    work_dir: str
    config = gooigi.TaskConfig(
        resources={"db": 1},
        max_attempts=3,
        timeout_seconds=300,
    )

    def requires(self) -> gooigi.Task:
        return ExtractRawData(date=self.date, work_dir=self.work_dir)

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"{self.work_dir}/orders_{self.date.isoformat()}.txt")

    def run(self) -> None:
        raw = self.input().read_text()
        self.set_status_message("Enriching orders")
        self.set_progress_percentage(50.0)
        self.output().write_text(f"orders({raw.strip()})\n")
        self.set_progress_percentage(100.0)
```

### Key Code Changes

1. **Replace `luigi.*Parameter()` with frozen dataclass fields**: Decorate tasks with `@dataclass(frozen=True)` and inherit from `gooigi.Task`. Standard typed fields — including `date`, `datetime`, `timedelta`, `Path`, `Enum`, `list`/`tuple`/`dict`, `T | None`, and nested `@dataclass` types — are automatically encoded to canonical JSON across the Temporal Workflow/Activity boundary and decoded back into typed Python objects inside Activities, the CLI (`--param date=2026-01-15`), and the Web UI.
2. **Move runtime policies into `TaskConfig`**: Replace class attributes like `resources = {...}` and global `luigi.cfg` retry/timeout settings with `config = TaskConfig(...)`.
3. **Prefer atomic target writes**: `LocalTarget.write_text()`, `write_json()`, and `temporary_path()` write to a sibling temp file and atomically `os.replace()`, preventing partial files on crash or retry.

## Moving from Single-Node to Distributed Workers

Classic Luigi pipelines often started on a single box using `LocalTarget` and `luigid`. Moving to distributed Temporal workers usually involves three steps:

### 1. Replace `LocalTarget` with Shared Storage Targets

On multi-host worker pools, tasks run on different machines, so `LocalTarget` only works if backed by a shared filesystem (NFS/EFS). For cloud object storage or databases, subclass `Target`:

```python
from dataclasses import dataclass
from gooigi import Target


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
from gooigi import create_worker, ensure_resource_manager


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

Trigger DAGs programmatically with `run_task()`, via the CLI (`gooigi module:Task --target-host localhost:7233 ...`), or on a recurring cadence using Temporal Schedules targeting `DAGWorkflow`.

## Execution Model: Processes vs. Threads

One of the biggest behavioral shifts when moving off classic Luigi is **how and where your `run()` code executes**.

### Before (Classic Luigi: Process-per-Task)

- Running `luigi --workers N` spawns up to `N` **ephemeral forked OS child processes** on a single machine (or runs inline in the main process when `--workers 1`).
- Each task gets its own process address space and GIL, and the OS reclaims all memory, file descriptors, and global state as soon as the child process exits.
- Hung tasks can be hard-killed via `SIGKILL` when a worker timeout fires.
- Downside: workers are tied to one host per CLI invocation, fork overhead adds up on many small tasks, and scaling across machines requires ad-hoc external orchestration.

### After (Gooigi: Long-Lived Workers + Thread Pool)

- You run **long-lived Temporal worker processes** scaled horizontally across hosts, containers, or Kubernetes pods (optionally separated by `task_queue`).
- Inside each worker process, `GooigiActivities` are `async def` activities that execute your synchronous `is_complete()`, `requires()`, and `run()` methods on Python's thread pool via `asyncio.to_thread()`.
- Running user code in threads inside an `async` worker keeps Temporal's event loop responsive for background heartbeats and async Workflow Updates (dynamic `yield` and resource acquisition), without requiring user tasks to be `async`.
- Tradeoffs: concurrent tasks inside the same worker process share memory and the Python GIL, worker processes stay alive across runs, and Python threads cannot be `SIGKILL`ed on timeout or cancellation.

### What You Should Do When Migrating

1. **Audit tasks for thread safety and process-global state**
   - Avoid `os.chdir()`, mutating `os.environ`, unguarded module-level globals, or non-thread-safe singletons (e.g., global `matplotlib.pyplot` state or shared non-thread-safe DB connections).
   - Use explicit paths (`Path`), pass settings through dataclass fields, and create per-task clients or thread-safe connection pools.
   - Clean up resources in `finally:` blocks (close files, DB cursors, temp directories, and large in-memory objects) so long-lived worker processes do not leak memory or file descriptors over time.

2. **Scale CPU-bound Python work with multiple worker *processes*, not threads**
   - I/O-bound tasks and C extensions that release the GIL (NumPy, Polars, PyArrow, DuckDB, HTTP/SQL calls) parallelize cleanly across threads in one worker.
   - Pure-Python CPU-bound loops share the GIL within a single worker process. To use multiple cores, run **multiple worker OS processes / container replicas** polling the same `task_queue` (for example, 1 worker process per CPU core), and instantiate `temporalio.worker.Worker` directly with `GooigiActivities` if you need to tune `max_concurrent_activities` per process.

3. **Set explicit I/O timeouts and isolate killable workloads in subprocesses**
   - Because Python threads cannot be forcibly killed, always set timeouts on HTTP, database, and RPC clients inside `run()`, alongside `TaskConfig(timeout_seconds=...)`.
   - Note that Gooigi's automatic background heartbeat loop keeps heartbeating while the worker process is alive — it detects worker crashes/OOMs, not deadlocked threads inside user code.
   - For tasks that use non-thread-safe native libraries, spawn external CLI tools (`dbt`, `spark-submit`, `ffmpeg`), or require hard `SIGKILL` termination on timeout, run them via `subprocess.run(..., timeout=...)` inside `run()`.

4. **Dynamic `yield` releases slots automatically (matching Luigi)**
   - Just like classic Luigi, yielding unmet dynamic dependencies closes the generator, releases both the worker activity slot and any held `ResourceManagerWorkflow` lease (marking the parent `PENDING_DYNAMIC`), and re-enters `run()` once the yielded dependencies finish.
   - Keep pre-`yield` logic idempotent and deterministic (or save intermediate state with `set_checkpoint()` / `get_last_checkpoint()`, which Gooigi carries durably across yield waves).
   - You can also write `async def run(self)` (including `async def` + `yield` async generators), `async def requires(self)` (with `await self.ainput()`), and `async def complete(self)` / async `Target.exists()` to run async I/O directly on the worker event loop.

## Production Pain Points Solved Along the Way

- **No central scheduler bottleneck or state loss**: Temporal persists workflow state durably. Orchestrator or worker crashes replay cleanly without restarting already-completed upstream tasks.
- **Mid-task checkpoint & resume**: Replace brittle custom state files with `set_checkpoint()` and `get_last_checkpoint()` so long-running batch tasks survive spot preemption or worker restarts.
- **Automatic downstream invalidation**: Stop manually deleting stale files across downstream tasks when logic or schemas change — bump `TaskConfig(version="2")` on the upstream task and let Merkle-hashed versioning recompute only affected branches.
- **Stateless observability**: Inspect live DAG status, progress bars, resource waiters, and full Python tracebacks in the Temporal Web UI or the optional `gooigi[ui]` web server with no separate database.

## Common Luigi Patterns & Current Gaps

Gooigi is intentionally compact. Here is how to handle classic Luigi conveniences that are not bundled directly:

- **`ExternalTask`**: Define a `Task` with `output()` pointing to the external asset and a `run()` that raises a descriptive error if the external data is missing:
  ```python
  @dataclass(frozen=True)
  class ExternalUpstreamFile(gooigi.Task):
      path: str

      def output(self) -> gooigi.LocalTarget:
          return gooigi.LocalTarget(self.path)

      def run(self) -> None:
          raise FileNotFoundError(f"Expected external target is missing: {self.path}")
  ```
- **`WrapperTask`**: Define a `Task` that returns its children from `requires()`, leaves `output()` as `None`, and keeps `run()` as a no-op (or overrides `complete()` to check that all upstream tasks are complete).
- **`RangeDaily` / backfill wrappers**: Trigger a Temporal Schedule per cadence, or run a parent task whose `requires()` returns the desired date range of tasks.
- **`significant=False` parameters**: Not currently supported; all dataclass fields (other than `config`) participate in `task_id()`.
- **Post-`run()` `complete()` verification**: Not re-checked automatically after `run()` returns; ensure `run()` writes targets atomically or raises on failure.
- **Scale & execution caveats**: See [Architecture](architecture.md) for details on single-DAG event history limits (~1,500–2,500 tasks), single-DAG vs. cross-DAG deduplication, and thread-based (`asyncio.to_thread`) activity execution.
