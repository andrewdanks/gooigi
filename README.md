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

Gooigi is a modern workflow engine modeled after [Luigi's](https://github.com/spotify/luigi) target-driven batch pipelines, executed on [Temporal](https://github.com/temporalio/temporal) for high scalability.

### Key Features
- Declarative, dynamic DAGs
- Simple 
- Versioned Targets
- Logical Concurrency Control
- Heartbeats
- Checkpoints
- Asyncio support
- Web UI

![Gooigi Web UI demo showing live task progress, dynamic yield fan-out, resource contention, and traceback inspection](docs/images/gooigi-demo.gif)

## Motivation

Luigi has an intuitive, declarative model for building dynamic DAGs, but it lacks scalability due to its centralized scheduler.  It also lacks modern Python idoms such as `dataclass`, type-safety, `asyncio`.  It's also unsuitable for Production as it lacks proper security and audit history.

Data Orchestration can be naturally modeled by durable execution, and Temporal provides that robust foundation needed for distributed workers and horizontally scalable scheduling. But Gooigi hides away the complexity of determinism and replays from Temporal while providing an opinionated data layer inspired by Luigi's Target-driven declarative model. 

### Improvements over Luigi

- Frozen `@dataclass` tasks supporting sync and `asyncio`
- Standard library types (`date`, `datetime`, `Path`, `UUID`, `Decimal`, `Enum`, collections).
- Versioned Targets
- Checkpoints
- Audit and history
- Security 

### Why Temporal?

- Luigi doesn't scale beyond O(10k) tasks at a time.  Temporal provides that ability to scale to millions.
- Those who enjoy Luigi's simple model do not need to worry about quickly outgrowing its limitations
- Temporal is easy to deploy and manage for small-to-medium scale.
- Can easily be extended to support multiple languages

## Install & Quickstart

```bash
pip install "gooigi[ui]"
# With cloud storage targets (S3, GCS, Azure via fsspec):
pip install "gooigi[ui,storage]"
```

Save a pipeline in `pipeline.py`:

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

Run it locally with an ephemeral Temporal server and inspect it in the Web UI (re-running skips completed tasks as `ALREADY_DONE`):

```bash
gooigi pipeline:DailyReport --local --ui --param date=2026-01-15
```

Or run it from Python against a Temporal server:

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

## Extended Example

From [`examples/hockey_stats.py`](examples/hockey_stats.py), showing heartbeat checkpoints, dynamic `yield` fan-out, resource limits, and cascading fingerprints:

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
        resources={"stats_api": 1},
        max_attempts=3,
        heartbeat_timeout_seconds=10,
    )

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"{self.data_dir}/boxscore_{self.game_id}.json")

    def run(self) -> None:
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
        box_targets = yield [
            FetchBoxScore(
                game_id=g["game_id"], matchup=g["matchup"], data_dir=self.data_dir
            )
            for g in games
        ]
        self.output().write_json([t.read_json() for t in box_targets])
```

Run it locally with the Web UI:

```bash
uv run gooigi examples.hockey_stats:PublishNightlyReport --local --ui \
  --param game_date=2026-01-15 --resource stats_api=2 --resource analytics_db=1
```

## CLI & Development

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

# Run the test suite (uses Temporal's local dev server, no external setup)
uv run pytest

# Run the hockey stats example locally (add --include-failure to see partial failure isolation)
uv run python examples/hockey_stats.py --include-failure
```

## Documentation

Full docs at [andrewdanks.github.io/gooigi](https://andrewdanks.github.io/gooigi/):

- [Getting Started](docs/getting-started.md)
- [Architecture & Tradeoffs](docs/architecture.md) (including [Limitations](docs/architecture.md#limitations))
- [Production Deployment](docs/guides/production.md)
- [Migrating from Classic Luigi](docs/migration-from-luigi.md)
- [CLI Reference](docs/cli.md) & [API Reference](docs/reference.md)
