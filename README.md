<p align="left">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/images/logo-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="docs/images/logo-light.svg" />
    <img alt="Gooigi" src="docs/images/logo-light.svg" height="84" />
  </picture>
</p>
<p align="left">
  <a href="https://github.com/andrewdanks/gooigi/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/andrewdanks/gooigi/actions/workflows/ci.yml/badge.svg" /></a>
  <a href="https://pypi.org/project/gooigi/"><img alt="PyPI" src="https://img.shields.io/pypi/v/gooigi.svg?color=2ea87e" /></a>
  <a href="https://pypi.org/project/gooigi/"><img alt="Python 3.12+" src="https://img.shields.io/badge/python-3.12%2B-2ea87e.svg" /></a>
  <a href="LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/license-MIT-475569.svg" /></a>
  <a href="https://andrewdanks.github.io/gooigi/"><img alt="Docs" src="https://img.shields.io/badge/docs-zensical-2ea87e.svg" /></a>
</p>

**Target-driven Python data pipelines backed by [Temporal](https://github.com/temporalio/temporal) durable execution** — a modern re-implementation of Spotify's **[Luigi](https://github.com/spotify/luigi)**.

![Gooigi Web UI demo showing live task progress, dynamic yield fan-out, resource contention, and traceback inspection](docs/images/gooigi-demo.gif)

## Why Gooigi?

Classic **Luigi** nailed the authoring model: tasks declare what artifacts they produce (`output()`) and what upstream tasks they need (`requires()`), and the engine resolves the DAG backwards from the target—skipping anything already materialized. Where Luigi fell short was operations: its single-process central scheduler (`luigid`) kept state in memory on one host and didn't scale horizontally.

Modern alternatives each make a heavy tradeoff:

- **Airflow, Dagster, and Prefect** require running and maintaining a dedicated scheduler database, asset catalog, and platform control plane.
- **Raw Temporal** gives you rock-solid distributed execution, retries, heartbeats, and horizontal workers—but makes data engineers write workflow determinism boilerplate and rebuild target checks, DAG deduplication, and task serialization from scratch.

**Gooigi combines Luigi's ergonomics with Temporal's runtime, with zero metadata database to operate.** You write plain frozen Python dataclasses with zero `temporalio` imports; Temporal manages distributed execution, retries, checkpoints, schedules, and history, while your storage targets remain the source of truth for what's complete.

## Key Features

- **Plain typed Python tasks**: Define `@dataclass(frozen=True)` tasks with zero `temporalio` imports, automatic stdlib type serialization (`date`, `datetime`, `timedelta`, `Path`, `UUID`, `Decimal`, `Enum`, `Literal`, collections, nested dataclasses), `param(significant=False)`, and native `async def` or sync methods.
- **Target-driven backward pruning**: Keep Luigi's `requires()` / `output()` / `input()` / `run()`, atomic `LocalTarget` and cloud `FsspecTarget` (S3, GCS, Azure), `ExternalTask`, `WrapperTask`, and post-`run()` output verification (`verify_complete=True`).
- **Dynamic `yield` fan-out**: Yield tasks mid-`run()` (sync or `async def`) when dependencies are only known at runtime. Yielding releases both the Temporal worker slot and any held resource leases until those dependencies finish.
- **Fenced global resource leases**: Enforce cluster-wide concurrency limits (`resources={"postgres": 2, "gpu": 1}`) via a durable `ResourceManagerWorkflow` with atomic multi-resource acquisition, FIFO fairness, automatic lease renewal, and self-healing TTLs.
- **Cascading target fingerprints**: Embed `self.fingerprint()` in `output()` paths or table names so bumping an upstream parameter or version field recomputes only affected downstream branches—with zero sidecar files.
- **Built-in durable ops & stateless Web UI**: Heartbeat checkpoints (`set_checkpoint()` / `get_last_checkpoint()`), dedicated worker queues (`task_queue="gpu"`), Temporal Cloud/mTLS, recurring `schedule_task()`, bounded `run_backfill()`, and a stateless `gooigi ui` server reading directly from Temporal.

## Classic Luigi → Gooigi

| Classic Luigi | Gooigi |
| --- | --- |
| `luigi.Task` + `luigi.DateParameter()` | `@dataclass(frozen=True)` + `date: datetime.date` |
| `luigi.Parameter(significant=False)` | `param(significant=False)` |
| `luigi.LocalTarget` | `gooigi.LocalTarget` (atomic write-then-rename) / `gooigi.FsspecTarget` |
| `yield DynamicTask(...)` | `yield DynamicTask(...)` (releases worker slot & resource lease) |
| `resources = {"db": 1}` + `luigid` | `config = TaskConfig(resources={"db": 1})` + `ResourceManagerWorkflow` |
| `luigid` Web UI + metadata DB | `gooigi ui` (stateless, reads directly from Temporal) |
| Cron + `luigi --module ...` | `gooigi.schedule_task(...)` / `gooigi.run_backfill(...)` |

## Install & Quickstart

```bash
pip install "gooigi[ui]"
# With cloud storage targets (S3, GCS, Azure via fsspec):
pip install "gooigi[ui,storage]"
```

Save a self-contained pipeline in `pipeline.py`:

```python
from dataclasses import dataclass
import datetime
import gooigi


@dataclass(frozen=True)
class FetchMetrics(gooigi.Task):
    date: datetime.date

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"/tmp/gooigi-demo/metrics_{self.date}.json")

    def run(self) -> None:
        self.output().write_json({"date": str(self.date), "visits": 42})


@dataclass(frozen=True)
class DailyReport(gooigi.Task):
    date: datetime.date

    def requires(self) -> gooigi.Task:
        return FetchMetrics(date=self.date)

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"/tmp/gooigi-demo/report_{self.date}.txt")

    def run(self) -> None:
        metrics = self.input().read_json()
        self.output().write_text(f"{metrics['date']}: {metrics['visits']} visits\n")
```

Run it locally with zero external setup and inspect it in the live Web UI (re-running skips completed tasks as `ALREADY_DONE`):

```bash
gooigi pipeline:DailyReport --local --ui --param date=2026-01-15
```

Or drive it programmatically from Python against any Temporal server:

```python
import asyncio
import datetime
import gooigi
from pipeline import DailyReport


async def main() -> None:
    client = await gooigi.connect_client("localhost:7233")
    async with gooigi.create_worker(client, task_queue="default"):
        summary = await gooigi.run_task(
            client,
            DailyReport(date=datetime.date(2026, 1, 15)),
            task_queue="default",
        )
        print(summary.format_ascii())


asyncio.run(main())
```

## Richer Example: Checkpoints, Dynamic Fan-Out & Resource Limits

An excerpt from [`examples/hockey_stats.py`](examples/hockey_stats.py) showing heartbeat checkpoints, dynamic `yield` fan-out, cluster-wide resource limits, and cascading version bumps:

```python
from collections.abc import Generator
from dataclasses import dataclass
import datetime
import gooigi


@dataclass(frozen=True)
class FetchBoxScore(gooigi.Task):
    game_id: str
    matchup: str
    data_dir: str = "/tmp/hockey"
    config = gooigi.TaskConfig(
        resources={"stats_api": 1},  # Cluster-wide concurrency limit across workers
        max_attempts=3,
        heartbeat_timeout_seconds=10,
    )

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"{self.data_dir}/boxscore_{self.game_id}.json")

    def run(self) -> None:
        # Resume mid-work from Temporal Heartbeat checkpoints on retry
        last_period: int = self.get_last_checkpoint(default=0)
        for period in range(last_period + 1, 4):
            self.set_status_message(f"{self.matchup}: ingesting period {period}/3")
            self.set_progress_percentage(round((period / 3) * 100, 1))
            self.set_checkpoint(period)
        self.output().write_json({"game_id": self.game_id, "matchup": self.matchup})


@dataclass(frozen=True)
class ComputeSkaterXG(gooigi.Task):
    game_date: datetime.date
    data_dir: str = "/tmp/hockey"
    model_version: str = "2"  # Bumping this changes self.fingerprint() downstream
    config = gooigi.TaskConfig(resources={"analytics_db": 1})

    def requires(self) -> gooigi.Task:
        return FetchGameSchedule(game_date=self.game_date, data_dir=self.data_dir)

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(
            f"{self.data_dir}/skater_xg_{self.game_date}_{self.fingerprint()}.json"
        )

    def run(self) -> Generator[list[gooigi.Task], list[gooigi.LocalTarget], None]:
        games = self.input().read_json()["games"]
        # Dynamically fan out; releases worker slot & DB lease while waiting
        box_targets = yield [
            FetchBoxScore(
                game_id=g["game_id"], matchup=g["matchup"], data_dir=self.data_dir
            )
            for g in games
        ]
        self.output().write_json([t.read_json() for t in box_targets])
```

Run it locally with the live Web UI:

```bash
uv run gooigi examples.hockey_stats:PublishNightlyReport --local --ui \
  --param game_date=2026-01-15 --resource stats_api=2 --resource analytics_db=1
```

## Production CLI & Development

Run against a Temporal server:

```bash
gooigi worker --target-host localhost:7233 --task-queue default --resource stats_api=2
gooigi ui --target-host localhost:7233 --port 8082

# Launch the Web UI directly without installing globally:
uvx --from "gooigi[ui]" gooigi ui --target-host localhost:7233
```

From a cloned repository:

```bash
uv sync --group dev --extra ui --extra storage

# Run the test suite (zero external setup via WorkflowEnvironment.start_local())
uv run pytest

# Run the hockey analytics demo locally (add --include-failure for partial failure isolation)
uv run python examples/hockey_stats.py --include-failure
```

## Documentation

Full documentation is hosted at [andrewdanks.github.io/gooigi](https://andrewdanks.github.io/gooigi/):

- [Getting Started](docs/getting-started.md)
- [Architecture & Tradeoffs](docs/architecture.md) (including [Limitations](docs/architecture.md#limitations))
- [Production Deployment](docs/guides/production.md)
- [Migrating from Classic Luigi](docs/migration-from-luigi.md)
- [CLI Reference](docs/cli.md) & [API Reference](docs/reference.md)
