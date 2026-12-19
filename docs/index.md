![Gooigi](images/logo-light.svg#only-light){ width="320" }
![Gooigi](images/logo-dark.svg#only-dark){ width="320" }

# Gooigi

**Target-driven Python data pipelines backed by [Temporal](https://github.com/temporalio/temporal) durable execution.**

Gooigi re-implements [Spotify's Luigi](https://github.com/spotify/luigi) programming model — `requires()`, `output()`, `input()`, and `run()` — on top of Temporal. You write plain frozen Python dataclasses with zero `temporalio` imports. Temporal handles distributed worker pools, durable state replay, retries, heartbeats, global resource leases, and execution history.

## Why Gooigi?

Classic Luigi got the authoring model right: tasks declare what artifacts they produce and what upstream tasks they depend on, and the engine resolves the graph backwards from the requested target, skipping anything already materialized. Where Luigi struggled was operations — its single-process central scheduler (`luigid`) could not scale horizontally, and state lived in memory on one host.

Most newer orchestrators trade away that model:

- **Schedule-first orchestrators** (like Airflow) center around static, imperative DAG graphs rather than target-driven backward resolution.
- **Raw Temporal** is an excellent durable execution runtime, but it is general-purpose. Data engineers have to build their own asset/target checks, DAG deduplication, and task parameter codecs — and learn workflow replay determinism rules that have little to do with writing ETL jobs.

Gooigi separates the two concerns: **user code stays inside Temporal Activities** (normal Python, sync or `async def`), while a single deterministic `DAGWorkflow` manages graph resolution, pruning, retries, and resource leases.

## Quick Example: Nightly Ice Hockey Analytics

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
        version="2",  # Bumping xG model version invalidates downstream reports
        resources={"analytics_db": 1},
    )

    def requires(self) -> gooigi.Task:
        return FetchGameSchedule(game_date=self.game_date, data_dir=self.data_dir)

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"{self.data_dir}/skater_xg_{self.game_date}.json")

    def run(self) -> Generator[list[gooigi.Task], list[gooigi.LocalTarget], None]:
        games = self.input().read_json()["games"]
        box_targets = yield [
            FetchBoxScore(game_id=g["game_id"], matchup=g["matchup"], data_dir=self.data_dir)
            for g in games
        ]
        self.output().write_json([t.read_json() for t in box_targets])
```

Run the full pipeline (`examples/hockey_stats.py`) locally with zero external setup and inspect the DAG live in the Web UI:

```bash
gooigi examples.hockey_stats:PublishNightlyReport --local --ui \
  --param game_date=2026-01-15 --resource stats_api=2 --resource analytics_db=1
```

Re-running the same command skips all completed tasks as `ALREADY_DONE`.

![Gooigi Web UI showing the nightly ice hockey analytics DAG, dynamic yields, and ComputeSkaterXG inspector](images/ui-screenshot.jpg)

<video controls muted loop playsinline width="100%" poster="images/ui-screenshot.jpg">
  <source src="images/gooigi-demo.mp4" type="video/mp4">
</video>

## Core Capabilities

<div class="grid cards" markdown>

-   **Typed Dataclass Tasks**

    ---

    Define tasks as `@dataclass(frozen=True)` with `date`, `datetime`, `timedelta`, `Path`, `Enum`, collections, nested dataclasses, and `param(significant=False)` for non-identity parameters.

-   **Target-Driven Execution & Cloud Storage**

    ---

    Use `LocalTarget` for atomic local files, `FsspecTarget` (`gooigi[storage]`) for S3/GCS/Azure/HDFS, or subclass `Target` for databases and custom stores. Includes `ExternalTask`, `WrapperTask`, and post-`run()` verification.

-   **Dynamic Dependencies & `async def`**

    ---

    Yield tasks mid-`run()` (sync or `async def`) to build runtime fan-outs. Yielding releases both the worker slot and any held resource lease until dependencies finish.

-   **Fair Global Resource Leases**

    ---

    `ResourceManagerWorkflow` enforces cluster-wide concurrency limits (`resources={"db": 2}`) with atomic multi-resource acquisition, FIFO waiter fairness, lease TTLs, and Continue-As-New.

-   **Cascading Merkle Versioning**

    ---

    Set `TaskConfig(version="2")` on an upstream task to automatically invalidate and recompute downstream targets (even across unversioned intermediates) while untouched branches stay `ALREADY_DONE`.

-   **Production Workers, Schedules & Web UI**

    ---

    Run `gooigi worker` pools with TLS/mTLS or Temporal Cloud API keys, trigger recurring runs with `schedule_task()` or `run_backfill()`, and monitor everything in the stateless `gooigi[ui]` server.

</div>

## Where to Go Next

- **[Getting Started](getting-started.md)** — Install Gooigi and build a typed, resumable pipeline step by step.
- **[Architecture](architecture.md)** — How Luigi primitives map onto Temporal, plus guarantees and limits.
- **[Production Deployment](guides/production.md)** — Temporal Cloud / mTLS, worker pools, resource lease tuning, schedules, and UI hardening.
- **[Migrating from Luigi](migration-from-luigi.md)** — Translate existing Luigi pipelines and adapt from forked processes to Temporal workers.
- **[CLI Reference](cli.md)** & **[API Reference](reference.md)** — Every command, flag, class, and helper.
