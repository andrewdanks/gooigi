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
  <a href="https://andrewdanks.github.io/gooigi/"><img alt="Docs" src="https://img.shields.io/badge/docs-mkdocs-2ea87e.svg" /></a>
</p>

Target-driven Python data pipelines backed by **[Temporal](https://github.com/temporalio/temporal)** durable execution — a modern re-implementation of Spotify's **[Luigi](https://github.com/spotify/luigi)**.

Gooigi keeps Luigi's `requires()` / `output()` / `input()` / `run()` mental model and runs it on Temporal's horizontally scalable runtime. You write plain `@dataclass(frozen=True)` tasks with zero `temporalio` imports; Temporal provides distributed worker pools, durable crash recovery, retries, heartbeats, global resource leases, and execution history.

![Gooigi Web UI showing an interactive DAG graph, dynamic yields, and task inspector](docs/images/ui-screenshot.jpg)

> **[Watch the Web UI demo (`docs/images/gooigi-demo.mp4`)](docs/images/gooigi-demo.mp4)** — live task progress, dynamic `yield` fan-out, global resource pool contention, and failure stack-trace inspection.

## Install

```bash
pip install "gooigi[ui]"
# With cloud storage targets (S3, GCS, Azure via fsspec):
pip install "gooigi[ui,storage]"

# Or launch the Web UI / CLI directly without installing globally:
uvx --from "gooigi[ui]" gooigi ui --target-host localhost:7233
```

## Example

From [`examples/hockey_stats.py`](examples/hockey_stats.py) — period checkpoints via heartbeats, dynamic `yield` fan-out, cluster-wide resource limits, and cascading version bumps:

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
        version="1",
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
    config = gooigi.TaskConfig(
        version="2",  # Bumping version invalidates downstream targets automatically
        resources={"analytics_db": 1},
    )

    def requires(self) -> gooigi.Task:
        return FetchGameSchedule(game_date=self.game_date, data_dir=self.data_dir)

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"{self.data_dir}/skater_xg_{self.game_date}.json")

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

Run it locally with zero external setup and watch it live in the Web UI (re-running skips completed branches as `ALREADY_DONE`):

```bash
uv run gooigi examples.hockey_stats:PublishNightlyReport --local --ui \
  --param game_date=2026-01-15 --resource stats_api=2 --resource analytics_db=1
```

## Features

- **Typed Dataclass Tasks**: Plain `@dataclass(frozen=True)` tasks with automatic serialization for `date`, `datetime`, `timedelta`, `Path`, `Enum`, `list`/`tuple`/`dict`, nested dataclasses, and `param(significant=False)` for non-identity parameters.
- **Target-Driven Execution**: `LocalTarget` (atomic temp-sibling writes), `FsspecTarget` (`gooigi[storage]` for S3/GCS/Azure/HDFS), `ExternalTask`, `WrapperTask`, and automatic post-`run()` target verification (`verify_complete=True`).
- **Dynamic `yield` & First-Class `async def`**: Yield tasks mid-`run()` (sync or `async def`) and receive their outputs directly (`a, b = yield [TaskA(), TaskB()]`), releasing both the worker activity slot and any held resource leases while yielded tasks execute.
- **Fair Global Resource Leases**: `ResourceManagerWorkflow` enforces cluster-wide concurrency limits (`resources={"stats_api": 2}`) with atomic multi-resource acquisition, FIFO waiter fairness, lease TTLs + renewal, and safe Continue-As-New under contention.
- **Cascading Merkle Versioning**: Set `TaskConfig(version="2")` on an upstream task to automatically invalidate and recompute downstream targets (including across unversioned intermediates) while untouched branches stay `ALREADY_DONE`.
- **Production Operations**: `connect_client()` (Temporal Cloud API keys, TLS, mTLS), `gooigi worker` pools with queue routing and graceful shutdown, `schedule_task()` (Temporal Schedules), `run_backfill()`, and a hardened stateless Web UI (`gooigi ui --read-only --allowed-modules ...`).

## Quickstart

```bash
uv sync

# Run the test suite (zero external setup via WorkflowEnvironment.start_local())
uv run pytest

# Run the example pipeline locally (pass --include-failure to see partial failure isolation)
uv run python examples/hockey_stats.py --include-failure

# Run it via the CLI with the live Web UI (requires `uv sync --extra ui`)
uv run gooigi examples.hockey_stats:PublishNightlyReport --local --ui \
  --param game_date=2026-01-15 --resource stats_api=2 --resource analytics_db=1

# Start a worker against a Temporal server
uv run gooigi worker --target-host localhost:7233 --task-queue default --resource stats_api=2

# Launch the stateless Web UI
uv run gooigi ui --target-host localhost:7233 --port 8082
```

## Documentation

- [Getting Started](docs/getting-started.md)
- [Architecture & Tradeoffs](docs/architecture.md)
- [Production Deployment](docs/guides/production.md)
- [Migrating from Classic Luigi](docs/migration-from-luigi.md)
- [CLI Reference](docs/cli.md) & [API Reference](docs/reference.md)

## Known Boundaries

- **Single-DAG history limit (~50k events)**: One `DAGWorkflow` comfortably fits ~1,500–2,500 tasks; split larger backfills across separate workflows with `run_backfill()`.
- **Single-DAG deduplication**: `_in_flight` deduplicates tasks within one `DAGWorkflow` run, not across two separate concurrent DAG runs targeting overlapping tasks.
- **Thread-based sync execution (`asyncio.to_thread`)**: `async def` task methods run natively on the worker event loop, while synchronous methods run in worker threads (sharing the GIL and unable to `SIGKILL` hung threads). Scale CPU-bound Python horizontally with multiple worker processes and set explicit I/O timeouts (or use `subprocess.run(..., timeout=...)` for external CLIs).
