# Temporal-Luigi

A modern Python re-implementation of Spotify's **[Luigi](https://github.com/spotify/luigi)** backed by **[Temporal](https://github.com/temporalio/temporal)**.

Luigi was once the most widely adopted Python workflow engine — powering production data pipelines at Stripe, Spotify, Foursquare, SeatGeek, and many others. It got a lot of core concepts right: its Target-driven model is intuitive, composable, and easy to build with. But it lacked true distributed execution and depended on a single-process scheduler that doesn't scale horizontally.

Modern alternatives exist, but follow very different philosophies. Airflow, for example, centers around schedule-driven, static DAGs rather than Asset/Target-driven backward resolution. And Temporal is general-purpose: it isn't data-centric, has no built-in concept of assets, and requires one to learn replay determinism and low-level orchestration primitives that aren't directly relevant to writing data pipelines.

**Temporal-Luigi** keeps Luigi's clean mental model and brings it onto a durable, distributed runtime with modern Python idioms while Temporal provides distributed worker pools, horizontally scalable scheduling, durable crash recovery, retries/timeouts, and more.

For teams still running legacy Luigi, it offers a practical pathway off the old scheduler that addresses many of its production pain points (see the [Migration Guide](docs/migration-from-luigi.md)). It also demonstrates the power and flexibility of **Durable Execution** (more to come in an upcoming blog post!)

![Temporal-Luigi Web UI showing an interactive DAG graph, task statuses, and full Python stack trace inspector](docs/images/ui-screenshot.jpg)

## Example

```python
from dataclasses import dataclass
import datetime
from temporal_luigi import LocalTarget, LuigiTask, TaskConfig


@dataclass(frozen=True)
class ScoreRegion(LuigiTask):
    date: datetime.date
    region: str
    config = TaskConfig(
        version="2",          # Bumping automatically invalidates downstream tasks
        resources={"db": 1},  # Cluster-wide concurrency limit across workers
        max_attempts=3,       # Durable retries with exponential backoff
    )

    def output(self) -> LocalTarget:
        return LocalTarget(
            f"/tmp/data/scores_{self.date.isoformat()}_{self.region}.json"
        )

    def run(self) -> None:
        # Resume mid-work from Temporal Heartbeat checkpoints on retry
        start: int = self.get_last_checkpoint(default=0)
        for batch in range(start, 5):
            self.set_progress_percentage(((batch + 1) / 5) * 100)
            self.set_checkpoint(batch + 1)
        self.output().write_json({"region": self.region, "batches": 5})


@dataclass(frozen=True)
class DailyRollup(LuigiTask):
    date: datetime.date
    config = TaskConfig(version="1")

    def requires(self) -> list[LuigiTask]:
        return [
            ScoreRegion(date=self.date, region=r)
            for r in ("us-east-1", "eu-west-1", "ap-southeast-1")
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"/tmp/data/rollup_{self.date.isoformat()}.json")

    def run(self) -> None:
        input_data = [t.read_json() for t in self.input()]
        self.output().write_json(input_data)
```

Run it locally with zero external setup and watch it live in the Web UI (re-running skips completed branches as `ALREADY_DONE`):

```bash
temporal-luigi pipeline:DailyRollup --local --ui \
  --param date=2026-01-15 --resource db=2
```

## Classic Features

* **Declarative DAGs**: `requires()`, `output()`, `input()`, `complete()`, and `run()` with single, `list`, and `dict` dependencies/targets, plus pluggable `Target` / `LocalTarget`.
* **Dynamic dependencies**: Yield tasks mid-`run()` and receive their outputs directly (`a, b = yield [TaskA(), TaskB()]`), with cycle detection.
* **Pruning & dedup**: Completed tasks are pruned as `ALREADY_DONE`; shared upstream tasks run once per DAG.
* **Global logical resources**: `TaskConfig(resources={"db": 2})` enforces cluster-wide concurrency limits.
* **Live progress & Summary**: `set_status_message()`, `set_progress_percentage()`, and Luigi's classic execution summary box with sibling fault isolation.
* **Full-fidelity local dev & testing**: Run and test complete pipelines (including retries, resources, and dynamic `yield`) with zero external infrastructure via `--local` or `WorkflowEnvironment.start_local()`.

## Improvements

* **Distributed & horizontally scalable**: Run tasks across distributed worker pools (including specialized queues like `task_queue="gpu"`) backed by Temporal's horizontally scalable scheduling — no single-process `luigid` bottleneck.
* **Type safety & rich typed parameters**: Plain `dataclass` tasks with PEP 561 typing replace `luigi.*Parameter()` descriptors, with a zero-dependency codec for `date`, `datetime`, `time`, `timedelta`, `Path`, `Enum`, `UUID`, `Decimal`, `Literal`, typed collections, nested dataclasses, and duck-typed Pydantic v2 models across Python, CLI flags, and Web UI forms.
* **Durable crash recovery**: Workflow state replays cleanly across orchestrator or worker crashes without restarting already-completed upstream tasks.
* **Heartbeat checkpoints & mid-work resume**: Persist progress with `set_checkpoint()` and resume on retry via `get_last_checkpoint()`.
* **Target versioning**: Set `TaskConfig(version="2")` on an upstream task to automatically invalidate and recompute downstream outputs while untouched branches stay `ALREADY_DONE`.
* **Per-task retries & timeouts**: Configure `max_attempts`, exponential backoff, and execution/heartbeat timeouts declaratively per task via `TaskConfig`.
* **Rich Web UI & audit history**: Interactive DAG graph (static + dynamic tasks), live progress bars/checkpoints, full Python stack traces, and global resource pool monitoring — backed directly by Temporal with zero separate database.

## Quickstart

```bash
uv sync

# Run the test suite (zero external setup via WorkflowEnvironment.start_local())
uv run pytest

# Run all 5 demos locally
uv run python examples/demo_pipeline.py

# Or run against `temporal server start-dev` to inspect everything in the Web UI (localhost:8233)
uv run python -m examples.demo_pipeline --target-host localhost:7233

# Run a single task via the CLI
uv run temporal-luigi examples.demo_pipeline:DailyReport --local \
  --param date=2026-01-15 --param work_dir=/tmp/temporal_luigi_cli --resource db=2

# Launch the optional stateless Web UI (install with `uv sync --extra ui` or `pip install 'temporal-luigi[ui]'`)
uv run temporal-luigi ui --target-host localhost:7233 --port 8082

# Or watch a local ephemeral run directly in the Web UI
uv run temporal-luigi examples.demo_pipeline:DailyReport --local --ui \
  --param date=2026-01-15 --param work_dir=/tmp/temporal_luigi_cli --resource db=2
```

## Architecture

Temporal-Luigi keeps user task code isolated inside Temporal Activities while `LuigiDAGWorkflow` handles backward pruning, diamond deduplication, dynamic `yield` updates, and cascading version hashes — alongside a `ResourceManagerWorkflow` Entity Workflow for global resource leases and a stateless Web UI querying Temporal directly.

See the [Architecture docs](https://andrewdanks.github.io/temporal-luigi/architecture/) for the full concept mapping, execution flow, and production tradeoffs.

## Limitations

Intentionally kept compact for learning and blog excerpts:

* **History size (~50k events)**: A single `LuigiDAGWorkflow` fits roughly 1,500–2,500 tasks; larger DAGs should split sub-DAGs into Child Workflows or use Local Activities for `is_complete`/`requires`.
* **Thread-based execution (`asyncio.to_thread`)**: Enables async `Client` Updates for `yield`, but shares the GIL, cannot `SIGKILL` hung threads, and background heartbeats won't detect deadlocks inside user `run()` code.
* **Single-DAG deduplication**: `_in_flight` deduplicates within one workflow run, not across concurrent DAGs.
* **Dynamic `yield` holds an activity slot**: Route parent generator tasks and leaf tasks to separate queues if fan-in could saturate a small worker pool.
* **Hard workflow termination & leases**: Normal failures/cancellations release leases in `finally:`, but force-terminating a workflow skips it — add lease TTLs and a FIFO/priority queue to `ResourceManagerWorkflow` for production.
* **Omitted Luigi extras**: No `WrapperTask`, `ExternalTask`, `RangeDaily`, cloud targets (`S3Target`, etc.), `significant=False` params, or post-`run()` `complete()` verification.
