# Migrating from Classic Luigi

Gooigi preserves [Luigi](https://github.com/spotify/luigi)'s target-driven `requires()` / `output()` / `input()` / `run()` model while replacing the single-process `luigid` scheduler with [Temporal](https://github.com/temporalio/temporal). Most pipeline code translates mechanically, and user task modules have zero `temporalio` imports.

## Concept Comparison

| Concept | Classic Luigi | Gooigi |
|---|---|---|
| Base classes | `luigi.Task`, `ExternalTask`, `WrapperTask` | `gooigi.Task`, `ExternalTask`, `WrapperTask` (`@dataclass(frozen=True)`) |
| Parameters | `luigi.Parameter()`, `DateParameter()`, `significant=False` | Typed dataclass fields + `gooigi.param(significant=False)` |
| Dependencies | `requires()` returning task / `list` / `dict` | Identical (`requires()`) |
| Targets | `LocalTarget`, `S3Target`, `GCSTarget`, custom `Target` | `LocalTarget`, `FsspecTarget` (`gooigi[storage]`), custom `Target` |
| Dynamic deps | `yield Task(...)` or `yield [...]` inside `run()` | Identical (`outputs = yield [...]`, sync or `async def`) |
| Logical resources | `resources = {"db": 1}` class attribute | `config = TaskConfig(resources={"db": 1})` |
| Retries & timeouts | `luigi.cfg` / `worker-retry-count` | `TaskConfig(max_attempts=..., non_retryable_error_types=..., timeout_seconds=...)` |
| Post-run verification | `complete()` checked after `run()` | `TaskConfig(verify_complete=True)` (on by default) |
| Worker routing | Manual multi-scheduler configs | `TaskConfig(task_queue="gpu")` + `gooigi worker --no-workflows` |
| Scheduling & backfills | Cron + `RangeDaily` | `schedule_task()` (Temporal Schedules) + `run_backfill()` |
| Execution model | Ephemeral forked OS processes on one host | Long-lived distributed workers (`async def` on event loop; sync in threads) |
| Progress & resume | `set_status_message()`, `set_progress_percentage()` | Identical, plus `set_checkpoint()` / `get_last_checkpoint()` |
| Local execution | `luigi --module ... --local-scheduler` | `gooigi module:Task --local` |

## Migrating a Task

=== "Before (Classic Luigi)"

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
        batch_size = luigi.IntParameter(default=500, significant=False)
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

=== "After (Gooigi)"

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
        batch_size: int = gooigi.param(default=500, significant=False)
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

1. **Replace `luigi.*Parameter()` with frozen dataclass fields**: Decorate tasks with `@dataclass(frozen=True)` and inherit from `gooigi.Task`. Use `gooigi.param(significant=False)` for parameters that should not affect `task_id()`.
2. **Move runtime policies into `TaskConfig`**: Replace class-level `resources = {...}` and global `luigi.cfg` retry/timeout settings with `config = TaskConfig(...)`.
3. **Atomic target writes**: `LocalTarget.open("w")`, `write_text()`, `write_bytes()`, `write_json()`, and `temporary_path()` write to a sibling temp file and atomically `os.replace()` on close (matching classic Luigi). For cloud storage, `FsspecTarget` (`gooigi[storage]`) provides atomic `open("w")`, `write_bytes()`, `write_text()`, and `write_json()` — aborting/discarding on exceptions on object stores (`s3://`, `gs://`, `az://`, `abfs://`) and staging via temp-file renames on POSIX-like filesystems.

## Execution Model: Processes vs. Threads

The biggest behavioral shift when moving off classic Luigi is how `run()` executes.

- **Classic Luigi** forks ephemeral OS child processes on a single host (`--workers N`). Each task has an isolated address space and GIL, and timeouts can send `SIGKILL`.
- **Gooigi** runs long-lived Temporal worker processes scaled across hosts or Kubernetes pods. Inside a worker, `async def` task methods run on the event loop while synchronous methods run in worker threads via `asyncio.to_thread()`.

### Practical Migration Checklist

1. **Audit for process-global state**: Remove `os.chdir()`, `os.environ` mutations, and shared non-thread-safe singletons (e.g., global `matplotlib.pyplot` state). Close files, temp dirs, and DB cursors in `finally:` blocks so long-lived workers do not leak descriptors.
2. **Scale CPU-bound Python with multiple worker processes**: I/O-bound tasks and GIL-releasing libraries (NumPy, Polars, PyArrow, DuckDB) parallelize across threads. Pure-Python CPU loops should run across multiple `gooigi worker` processes/containers with low `--max-concurrent-activities`.
3. **Set explicit client I/O timeouts**: Python threads cannot be `SIGKILL`ed. Always set timeouts on HTTP/DB clients alongside `TaskConfig(timeout_seconds=...)`, and use `subprocess.run(..., timeout=...)` for external CLIs or killable workloads.
4. **Keep pre-`yield` code idempotent**: Just like classic Luigi, yielding dynamic dependencies releases the worker slot and resource lease (`PENDING_DYNAMIC`) and re-enters `run()` once yielded tasks finish. Use `set_checkpoint()` / `get_last_checkpoint()` to carry state across yield waves.

## Remaining Differences to Plan Around

- **Single-DAG vs. cross-DAG deduplication**: `_in_flight` deduplicates tasks within one `DAGWorkflow` execution, not across two separate concurrent DAG runs targeting the same task. Keep `run()` idempotent and use atomic target writes or `resources` locks when concurrent schedules can overlap.
- **Single-workflow history limit**: One `DAGWorkflow` comfortably handles ~1,500–2,500 tasks before approaching Temporal's 50,000-event limit. Split larger backfills into separate DAG runs using `run_backfill()`.
- **See [Production Deployment](guides/production.md)** for running `gooigi worker` pools, TLS/Temporal Cloud setup, `schedule_task()`, and securing `gooigi ui`.
