# Getting Started

## Installation

Requires Python **3.12+**.

```bash
uv add temporal-luigi
# or
pip install temporal-luigi
```

## Your First Pipeline

Define tasks as frozen dataclasses inheriting from `LuigiTask`. Notice that user task modules never import `temporalio`:

```python
from dataclasses import dataclass
from temporal_luigi import LocalTarget, LuigiTask


@dataclass(frozen=True)
class Extract(LuigiTask):
    date: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/raw_{self.date}.txt")

    def run(self) -> None:
        self.output().write_text(f"events:{self.date}\n")


@dataclass(frozen=True)
class Summarize(LuigiTask):
    date: str
    work_dir: str

    def requires(self) -> LuigiTask:
        return Extract(date=self.date, work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/summary_{self.date}.txt")

    def run(self) -> None:
        raw = Extract(date=self.date, work_dir=self.work_dir).output().read_text()
        self.output().write_text(f"summary({raw.strip()})\n")
```

Run the pipeline against an ephemeral local Temporal server (zero external infrastructure required) or against a running Temporal server:

```python
import asyncio
from temporalio.testing import WorkflowEnvironment
from temporal_luigi import create_worker, run_task


async def main() -> None:
    async with (
        await WorkflowEnvironment.start_local() as env,
        create_worker(env.client, task_queue="default"),
    ):
        summary = await run_task(
            env.client,
            Summarize(date="2026-01-15", work_dir="/tmp/luigi_demo"),
        )
        print(summary.format_ascii())


asyncio.run(main())
```

## Dynamic `yield` Dependencies

If dependencies are only known at runtime, make `run()` a generator and `yield` a `LuigiTask` or `list[LuigiTask]`:

```python
from collections.abc import Generator
from dataclasses import dataclass
from temporal_luigi import LocalTarget, LuigiTask


@dataclass(frozen=True)
class ProcessPartition(LuigiTask):
    partition: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/part_{self.partition}.txt")

    def run(self) -> None:
        self.output().write_text(f"done:{self.partition}\n")


@dataclass(frozen=True)
class DynamicRollup(LuigiTask):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/rollup.txt")

    def run(self) -> Generator[list[LuigiTask], None, None]:
        parts = [
            ProcessPartition(partition=p, work_dir=self.work_dir)
            for p in ("us-east", "eu-west", "ap-south")
        ]
        yield parts
        combined = "".join(p.output().read_text() for p in parts)
        self.output().write_text(combined)
```

## Global Logical Resources

Limit concurrency against shared external systems (databases, GPUs, rate-limited APIs) by declaring `resources` on a task and starting `ResourceManagerWorkflow`:

```python
from dataclasses import dataclass, field
from temporal_luigi import (
    DEFAULT_RESOURCE_MANAGER_ID,
    LuigiTask,
    ensure_resource_manager,
    run_task,
)


@dataclass(frozen=True)
class DbQueryTask(LuigiTask):
    query_id: int
    resources: dict[str, int] = field(default_factory=lambda: {"db": 1})

    def run(self) -> None: ...
```

Before calling `run_task`, call `ensure_resource_manager(client, capacity={"db": 2})` and pass `resource_manager_id=DEFAULT_RESOURCE_MANAGER_ID` to `run_task(...)`.
