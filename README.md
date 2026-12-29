<p align="left">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/andrewdanks/gooigi/main/docs/images/logo-dark.svg" />
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/andrewdanks/gooigi/main/docs/images/logo-light.svg" />
    <img alt="Gooigi" src="https://raw.githubusercontent.com/andrewdanks/gooigi/main/docs/images/logo-light.svg" height="84" />
  </picture>
</p>
<p align="left">
  <a href="https://github.com/andrewdanks/gooigi/actions/workflows/ci.yml"><img alt="CI" src="https://github.com/andrewdanks/gooigi/actions/workflows/ci.yml/badge.svg" /></a>
  <a href="https://pypi.org/project/gooigi/"><img alt="PyPI" src="https://img.shields.io/pypi/v/gooigi.svg?color=2ea87e" /></a>
  <a href="https://pypi.org/project/gooigi/"><img alt="Python 3.12+" src="https://img.shields.io/badge/python-3.12%2B-2ea87e.svg" /></a>
  <a href="https://github.com/andrewdanks/gooigi/blob/main/LICENSE"><img alt="License: MIT" src="https://img.shields.io/badge/license-MIT-475569.svg" /></a>
  <a href="https://andrewdanks.github.io/gooigi/"><img alt="Docs" src="https://img.shields.io/badge/docs-zensical-2ea87e.svg" /></a>
</p>

Gooigi is a modern workflow engine modeled after [Luigi's](https://github.com/spotify/luigi) target-driven batch pipelines, executed on [Temporal](https://github.com/temporalio/temporal) for high scalability.

### Key Features

- **Declarative, dynamic DAGs**: Tasks declare dependencies and outputs up front, and can fan out new dependencies mid-run based on runtime data.
- **Simple API**: Minimal-boilerplate Python dataclasses with native sync and async support.
- **Versioned targets**: Skip already-materialized outputs automatically, and only recompute affected downstream tasks when an upstream parameter or version changes.
- **Logical concurrency control**: Enforce cluster-wide limits on shared resources with FIFO queuing.
- **Checkpoints**: Persist intermediate progress so retried tasks resume where they left off.
- **Durable backfills & schedules**: Run recurring schedules and bounded-concurrency backfills that survive disconnects.
- **Lifecycle hooks**: Run setup, completion, retry, failure, and timeout hooks (e.g. alerts, audit logs) on any task.
- **Fast local testing & dry-run planning**: Run DAGs in-process (`gooigi.run_local()`) or preview what will run vs skip (`gooigi plan`) with zero external infrastructure.
- **Heartbeats**: Detect stalled workers promptly and report live status and progress during long-running tasks.
- **Web UI & CLI**: Inspect and manage DAG runs, backfills, schedules, resources, and tracebacks.

![Gooigi Web UI demo showing live task progress, dynamic yield fan-out, resource contention, and traceback inspection](https://raw.githubusercontent.com/andrewdanks/gooigi/main/docs/images/gooigi-demo.gif)

## Motivation

Luigi's target-driven model is an intuitive, declarative way to build batch pipelines and dynamic DAGs: each task declares what it needs (`requires()`) and what it produces (`output()`), and the runner skips any task whose target already exists. In practice, Luigi is held back by its single-process central scheduler, its lack of modern Python idioms (`dataclass`, type safety, `asyncio`), and the absence of production-grade security and audit history.

Data orchestration maps naturally to durable execution. Temporal provides distributed workers, retries, and horizontally scalable scheduling out of the box. Gooigi hides Temporal's determinism and replay rules behind an opinionated data layer modeled on Luigi's target-driven API.

### Improvements over Luigi

- **Modern Python tasks**: Frozen dataclasses with full static type checking and native sync/async support, replacing custom `Parameter` descriptors.
- **Standard library types**: Automatic serialization for dates, datetimes, timedeltas, paths, UUIDs, decimals, enums, literals, and collections.
- **Versioned targets**: Hash-based DAG fingerprinting automatically invalidates affected downstream outputs when an upstream parameter or version changes.
- **Per-task retries & fail-fast errors**: Configure retry limits, exponential backoff, and non-retryable error types per task.
- **Built-in scheduling & backfills**: Native timezone-aware schedules and durable, bounded-concurrency backfills replacing external cron scripts and `RangeDaily`.
- **Operational CLI**: Manage runs, backfills, and schedules directly from the CLI.
- **Prometheus metrics**: Built-in worker and per-task-class outcome and duration metrics.
- **Audit & history**: Every run, retry, resource wait, and failure is persisted in Temporal event history rather than ephemeral in-memory `luigid` state.
- **Security**: Built-in support for Temporal Cloud, API keys, mTLS, namespace isolation, and custom payload encryption.

### Why Temporal?

- **Scalability**: Luigi does not scale past O(10k) active tasks on a single scheduler. Running on Temporal lets teams who like Luigi's model scale across distributed workers, schedules, and backfills without outgrowing it.
- **Simple to operate**: Temporal is straightforward to run locally (`--local`), self-host for small-to-medium scale, or use via Temporal Cloud.
- **Durable execution**: Worker crashes, deployments, retries, heartbeats, and long waits are handled by Temporal instead of custom scheduler state.
- **Multi-language extensibility**: Because tasks run as Temporal activities over standard payloads, the architecture can be extended to workers in other Temporal-supported languages without changing the orchestration layer.

## Quickstart

```bash
pip install "gooigi[ui]"
# Cloud storage (S3/GCS/Azure via fsspec; also install backend e.g. s3fs or gcsfs):
pip install "gooigi[ui,storage]" s3fs
```

Save the following as `pipeline.py` (or try [`examples/simple.py`](https://github.com/andrewdanks/gooigi/blob/main/examples/simple.py) in a cloned repo):

```python
# pipeline.py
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

Preview the execution plan locally without starting Temporal, then run it with an ephemeral Temporal server and inspect it in the Web UI (re-running skips completed tasks as `ALREADY_DONE`):

```bash
gooigi plan pipeline:DailyReport --param date=2026-01-15
gooigi pipeline:DailyReport --local --ui --param date=2026-01-15
```

Or run it from Python against a Temporal server (or in-process with `gooigi.run_local(DailyReport(...))` for unit tests):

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
            options=gooigi.RunOptions(task_queue="default"),
        )
        print(summary.format())


asyncio.run(main())
```

## Extended Example

Adapted from [`examples/hockey_stats.py`](https://github.com/andrewdanks/gooigi/blob/main/examples/hockey_stats.py), showing heartbeat checkpoints, dynamic `yield` fan-out, resource limits, and versioning (also see [`examples/lakehouse_duckdb.py`](https://github.com/andrewdanks/gooigi/blob/main/examples/lakehouse_duckdb.py) for an S3 + DuckDB Parquet lakehouse pipeline with a custom SQL partition `Target`):

```python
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

    def run(self) -> gooigi.Yields[list[gooigi.LocalTarget]]:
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

# Schedule with an IANA timezone and logical date injection
gooigi schedule pipeline:DailyReport --schedule-id daily-la \
  --cron "0 6 * * *" --timezone America/Los_Angeles \
  --logical-date-param date --param date=2026-01-01

# Launch a durable daily backfill (detached) and inspect or cancel it
gooigi backfill pipeline:DailyReport \
  --date-param date --start 2026-01-01 --end 2026-01-07 \
  --max-concurrency 4 --detach
gooigi backfills list
gooigi runs list --status RUNNING
gooigi schedules list

# Dry-run plan or force re-run root task (or --force-upstream for non-ExternalTask DAG)
gooigi plan pipeline:DailyReport --param date=2026-01-15
gooigi pipeline:DailyReport --param date=2026-01-15 --force

# Launch the Web UI directly without installing globally:
uvx --from "gooigi[ui]" gooigi ui --target-host localhost:7233
```

From a cloned `gooigi` repo:

```bash
uv sync --group dev --extra ui --extra storage

# Run the test suite (uses Temporal's local dev server, no external setup)
uv run pytest

# Run the hockey stats example locally (add --include-failure to see partial failure isolation)
uv run python examples/hockey_stats.py --include-failure
```

## Documentation

Full docs at [andrewdanks.github.io/gooigi](https://andrewdanks.github.io/gooigi/):

- [Getting Started](https://andrewdanks.github.io/gooigi/getting-started/)
- [Architecture & Tradeoffs](https://andrewdanks.github.io/gooigi/architecture/) (including [Limitations](https://andrewdanks.github.io/gooigi/architecture/#limitations))
- [Production Deployment](https://andrewdanks.github.io/gooigi/guides/production/)
- [Migrating from Classic Luigi](https://andrewdanks.github.io/gooigi/migration-from-luigi/)
- [CLI Reference](https://andrewdanks.github.io/gooigi/cli/) & [API Reference](https://andrewdanks.github.io/gooigi/reference/)
