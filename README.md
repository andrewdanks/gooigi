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

- **Declarative, dynamic DAGs**: Tasks declare their dependencies and outputs up front, and can fan-out tasks mid-run when dependencies depend on runtime data.
- **Simple API**: Tasks are minimal boilerplate, simple Python dataclasses
- **Versioned Targets**: Each task declares an output target whose existence determines whether the task is already done and can be skipped. Changing an upstream parameter or version field only recomputes affected downstream tasks.
- **Logical concurrency control**: Enforce cluster-wide limits on shared resources with FIFO queuing.
- **Checkpoints**: Persist intermediate progress so retried tasks resume where they left off.
- **Durable backfills & schedules**: Run daily, hourly, or sub-daily backfills and schedule cron jobs.
- **Lifecycle hooks & alerting**: Run setup, completion, or failure hooks (e.g. Slack/webhook alerts, audit logs) on any task.
- **Heartbeats**: Detect stalled workers promptly and report live status messages and progress percentages during long-running tasks.
- **Web UI & CLI**: Inspect live DAG runs, progress, and tracebacks or manage runs, backfills, and schedules

![Gooigi Web UI demo showing live task progress, dynamic yield fan-out, resource contention, and traceback inspection](docs/images/gooigi-demo.gif)

## Motivation

Luigi's target-driven model is an intuitive, declarative way to build batch pipelines and dynamic DAGs: each task declares what it needs (`requires()`) and what it produces (`output()`), and the runner skips any task whose target already exists. In practice, Luigi is held back by its single-process central scheduler, its lack of modern Python idioms (`dataclass`, type safety, `asyncio`), and the absence of production-grade security and audit history.

Data orchestration maps naturally to durable execution. Temporal provides distributed workers, retries, and horizontally scalable scheduling out of the box. Gooigi hides Temporal's determinism and replay rules behind an opinionated data layer modeled on Luigi's target-driven API.

### Improvements over Luigi

- **Modern Python tasks**: Frozen `@dataclass` tasks with full static type checking and native sync / `asyncio` support, replacing Luigi's custom `Parameter` descriptors.
- **Standard library types**: Automatic serialization for `date`, `datetime`, `timedelta`, `Path`, `UUID`, `Decimal`, `Enum`, `Literal`, collections, and more.
- **Versioned targets**: `self.fingerprint()` hashes a task's significant parameters and upstream dependency graph so downstream outputs invalidate automatically when an upstream parameter or version changes.
- **Per-task retries and fail-fast errors**: Configure `max_attempts`, exponential backoff, and `non_retryable_error_types` per task via `TaskConfig` so transient failures retry automatically while bad inputs fail immediately.
- **Operational CLI**: Manage runs, backfills, and schedules directly with `gooigi runs`, `gooigi backfills`, and `gooigi schedules`.
- **Prometheus metrics**: Export Temporal SDK worker metrics and per-task-class counters and duration histograms (`gooigi_task_outcomes`, `gooigi_task_run_attempts`, `gooigi_task_run_duration`) via `gooigi worker --prometheus-address` or `connect_client(..., prometheus_bind_address=...)`.
- **Audit and history**: Every run, retry, resource wait, and failure is recorded in Temporal's persistent event history rather than ephemeral in-memory `luigid` state.
- **Security**: Built-in support for Temporal Cloud, API keys, mTLS, namespace isolation, and custom payload codecs for encryption at rest.

### Why Temporal?

- **Scale without changing models**: Luigi does not scale past O(10k) active tasks on a single scheduler. Running on Temporal lets teams who like Luigi's model scale across distributed workers, schedules, and backfills without outgrowing it.
- **Simple to operate**: Temporal is straightforward to run locally (`--local`), self-host for small-to-medium scale, or use via Temporal Cloud.
- **Durable execution**: Worker crashes, deployments, retries, heartbeats, and long waits are handled by Temporal instead of custom scheduler state.
- **Multi-language extensibility**: Because tasks run as Temporal activities over standard payloads, the architecture can be extended to workers in other Temporal-supported languages without changing the orchestration layer.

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
            options=gooigi.RunOptions(task_queue="default"),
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

# Schedule with an IANA timezone and force-rerun support
gooigi schedule pipeline:DailyReport --schedule-id daily-la \
  --cron "0 6 * * *" --timezone America/Los_Angeles --logical-date-param date

# Launch a durable hourly backfill (detached) and inspect or cancel it
gooigi backfill pipeline:HourlyReport \
  --date-param hour --start 2026-01-01T00:00:00Z --end 2026-01-01T23:00:00Z \
  --step-hours 1 --max-concurrency 4 --detach
gooigi backfills list
gooigi runs list --status RUNNING
gooigi schedules list

# Force re-run even when output targets already exist
gooigi pipeline:DailyReport --param date=2026-01-15 --force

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
