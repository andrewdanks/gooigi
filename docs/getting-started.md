# Getting Started

## Installation

Requires Python **3.12+**.

```bash
uv add gooigi
# or
pip install gooigi
```

## Your First Pipeline

Define tasks as frozen dataclasses inheriting from `gooigi.Task` (or `from gooigi import Task`). Standard typed fields (`date`, `datetime`, `timedelta`, `Path`, `Enum`, `list`/`tuple`/`dict`, `T | None`, and nested dataclasses) are automatically encoded and decoded across Temporal, the CLI, and the Web UI — and user task modules never import `temporalio`:

```python
from dataclasses import dataclass
import datetime
import gooigi


@dataclass(frozen=True)
class Extract(gooigi.Task):
    date: datetime.date
    work_dir: str

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"{self.work_dir}/raw_{self.date.isoformat()}.txt")

    def run(self) -> None:
        self.output().write_text(f"events:{self.date.isoformat()}\n")


@dataclass(frozen=True)
class Summarize(gooigi.Task):
    date: datetime.date
    work_dir: str

    def requires(self) -> gooigi.Task:
        return Extract(date=self.date, work_dir=self.work_dir)

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(
            f"{self.work_dir}/summary_{self.date.isoformat()}.txt"
        )

    def run(self) -> None:
        raw = self.input().read_text()
        self.output().write_text(f"summary({raw.strip()})\n")
```

Run the pipeline against an ephemeral local Temporal server (zero external infrastructure required) or against a running Temporal server:

```python
import asyncio
import datetime
from temporalio.testing import WorkflowEnvironment
from gooigi import create_worker, run_task


async def main() -> None:
    async with (
        await WorkflowEnvironment.start_local() as env,
        create_worker(env.client, task_queue="default"),
    ):
        summary = await run_task(
            env.client,
            Summarize(date=datetime.date(2026, 1, 15), work_dir="/tmp/gooigi_demo"),
        )
        print(summary.format_ascii())


asyncio.run(main())
```

## Dynamic `yield` Dependencies & `async def` Tasks

If dependencies are only known at runtime, make `run()` a sync or `async def` generator and `yield` a `Task` or `list[Task]`. Just like classic Luigi, yielding unmet dependencies releases both the worker activity slot and any held logical resource leases (marking the task `PENDING_DYNAMIC`) while the yielded tasks execute, then resumes and fast-forwards already-resolved yields:

```python
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from gooigi import LocalTarget, Task


@dataclass(frozen=True)
class ProcessPartition(Task):
    partition: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/part_{self.partition}.txt")

    async def run(self) -> None:
        self.output().write_text(f"done:{self.partition}\n")


@dataclass(frozen=True)
class DynamicRollup(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/rollup.txt")

    async def run(self) -> AsyncGenerator[list[Task], list[LocalTarget]]:
        outputs = yield [
            ProcessPartition(partition=p, work_dir=self.work_dir)
            for p in ("us-east", "eu-west", "ap-south")
        ]
        combined = "".join(target.read_text() for target in outputs)
        self.output().write_text(combined)
```

`requires()` (paired with `await self.ainput()`), `complete()`, and custom `Target` methods (`exists()`, `version_matches()`, `record_version()`) also support `async def`.

## Global Logical Resources

Limit concurrency against shared external systems (databases, GPUs, rate-limited APIs) by declaring `TaskConfig(resources=...)` on a task and starting `ResourceManagerWorkflow`:

```python
from dataclasses import dataclass
from gooigi import (
    DEFAULT_RESOURCE_MANAGER_ID,
    Task,
    TaskConfig,
    ensure_resource_manager,
    run_task,
)


@dataclass(frozen=True)
class DbQueryTask(Task):
    query_id: int
    config = TaskConfig(resources={"db": 1})

    def run(self) -> None: ...
```

Before calling `run_task`, call `ensure_resource_manager(client, capacity={"db": 2})` and pass `resource_manager_id=DEFAULT_RESOURCE_MANAGER_ID` to `run_task(...)`.

## Resuming Mid-Work with Heartbeat Checkpoints

Long-running tasks can persist incremental progress into Temporal Activity Heartbeat details using `set_checkpoint()`, `set_status_message()`, and `set_progress_percentage()`, then resume right where they left off on retry via `get_last_checkpoint()` / `get_last_progress()`:

```python
from dataclasses import dataclass
from gooigi import LocalTarget, Task, TaskConfig


@dataclass(frozen=True)
class ResumableBatchJob(Task):
    total_items: int
    work_dir: str
    config = TaskConfig(
        max_attempts=3,
        retry_initial_interval_seconds=0.5,
        heartbeat_timeout_seconds=10,
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/resumable_batch.json")

    def run(self) -> None:
        # Hydrated automatically from Temporal's activity.info().heartbeat_details
        processed: list[int] = list(self.get_last_checkpoint(default=[]))
        resumed_from = len(processed)

        for idx in range(resumed_from, self.total_items):
            processed.append(idx)
            self.set_status_message(
                f"Processed item {len(processed)}/{self.total_items}"
            )
            self.set_progress_percentage((len(processed) / self.total_items) * 100.0)
            self.set_checkpoint(list(processed))

        self.output().write_json({"processed": processed, "resumed_from": resumed_from})
```

See Demo 4 in `examples/demo_pipeline.py` for a runnable crash-and-resume demonstration.

!!! warning "Heartbeat checkpoints are best-effort bookmarks"
    Temporal throttles heartbeats asynchronously (up to `min(heartbeat_timeout * 0.8, 60s)`), so a crash before the next flush can lose recent progress. Treat `set_checkpoint()` as an at-least-once cursor for **idempotent** batch work (keeping payloads small, e.g., an offset or page token) rather than a transactional commit log. See [Architecture](architecture.md#heartbeat-checkpoints-set_checkpoint-get_last_checkpoint) for details.

## Cascading Target Versioning

Opt into Merkle-hashed cascading invalidation by setting `TaskConfig(version=...)`. When an upstream task bumps its version (e.g. `"1"` -> `"2"`), downstream tasks automatically recompute while untouched branches stay `ALREADY_DONE`:

```python
from dataclasses import dataclass
from gooigi import LocalTarget, Task, TaskConfig


@dataclass(frozen=True)
class ExtractUsers(Task):
    work_dir: str
    config = TaskConfig(version="2")  # Bumping from "1" invalidates downstream!

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/users.json")

    def run(self) -> None:
        self.output().write_json({"schema": self.config.version})


@dataclass(frozen=True)
class BuildReport(Task):
    work_dir: str
    config = TaskConfig(version="1")

    def requires(self) -> Task:
        return ExtractUsers(work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/report.json")

    def run(self) -> None:
        users = self.input().read_json()
        self.output().write_json({"report_from": users["schema"]})
```
