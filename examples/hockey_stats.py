"""Realistic Ice Hockey Analytics Pipeline (Gooigi Demo).

Builds a nightly NHL-style analytics report (skater Expected Goals / xG,
goalie Goals Saved Above Expected / GSAx, and standings) while showcasing:

- Typed dataclass tasks + ``param(significant=False)`` for runtime tuning
- Static diamond dependencies + dynamic ``yield`` fan-out per game on the slate
- Automatic deduplication when two downstream tasks yield the same ``FetchBoxScore``
- Global logical resource leases (``stats_api``, ``analytics_db``)
- Heartbeat progress bars and checkpoint/resume across periods
- Cascading Merkle versioning (``ComputeSkaterXG`` v2)
- Idempotent re-runs (``ALREADY_DONE``) and partial failure isolation

Run directly with zero external setup::

    uv run python examples/hockey_stats.py

Or launch interactively with the Gooigi Web UI::

    uv run gooigi examples.hockey_stats:PublishNightlyReport --local --ui \
      --param game_date=2026-01-15 --resource stats_api=2 --resource analytics_db=1
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Generator
from dataclasses import dataclass, field
import datetime
from pathlib import Path
import tempfile
import time
from typing import Any

from temporalio.client import Client, WorkflowFailureError
from temporalio.testing import WorkflowEnvironment

from gooigi import (
    DEFAULT_RESOURCE_MANAGER_ID,
    LocalTarget,
    Task,
    TaskConfig,
    create_worker,
    ensure_resource_manager,
    extract_summary_from_error,
    param,
    run_task,
)

# ---------------------------------------------------------------------------
# Deterministic sample league data (no network required)
# ---------------------------------------------------------------------------

_ROSTERS: dict[str, dict[str, Any]] = {
    "EDM": {
        "name": "Edmonton Oilers",
        "skaters": ["Connor McDavid", "Leon Draisaitl", "Evan Bouchard"],
        "goalie": "Stuart Skinner",
    },
    "COL": {
        "name": "Colorado Avalanche",
        "skaters": ["Nathan MacKinnon", "Cale Makar", "Mikko Rantanen"],
        "goalie": "Mackenzie Blackwood",
    },
    "FLA": {
        "name": "Florida Panthers",
        "skaters": ["Aleksander Barkov", "Matthew Tkachuk", "Sam Reinhart"],
        "goalie": "Sergei Bobrovsky",
    },
    "CAR": {
        "name": "Carolina Hurricanes",
        "skaters": ["Sebastian Aho", "Andrei Svechnikov", "Seth Jarvis"],
        "goalie": "Pyotr Kochetkov",
    },
    "TOR": {
        "name": "Toronto Maple Leafs",
        "skaters": ["Auston Matthews", "William Nylander", "Mitch Marner"],
        "goalie": "Joseph Woll",
    },
    "DAL": {
        "name": "Dallas Stars",
        "skaters": ["Jason Robertson", "Roope Hintz", "Miro Heiskanen"],
        "goalie": "Jake Oettinger",
    },
}

_SLATE: list[dict[str, Any]] = [
    {
        "game_id": "2025020712",
        "away": "EDM",
        "home": "COL",
        "matchup": "EDM@COL",
        "away_goals": 4,
        "home_goals": 3,
        "skater_lines": [
            {
                "player": "Connor McDavid",
                "team": "EDM",
                "g": 2,
                "a": 1,
                "sog": 6,
                "xg": 1.42,
                "cf_pct": 61.5,
            },
            {
                "player": "Leon Draisaitl",
                "team": "EDM",
                "g": 1,
                "a": 2,
                "sog": 5,
                "xg": 1.08,
                "cf_pct": 58.2,
            },
            {
                "player": "Nathan MacKinnon",
                "team": "COL",
                "g": 1,
                "a": 2,
                "sog": 7,
                "xg": 1.35,
                "cf_pct": 56.8,
            },
            {
                "player": "Cale Makar",
                "team": "COL",
                "g": 1,
                "a": 1,
                "sog": 4,
                "xg": 0.64,
                "cf_pct": 59.1,
            },
        ],
        "goalie_lines": [
            {"player": "Stuart Skinner", "team": "EDM", "sa": 33, "ga": 3, "xga": 3.55},
            {
                "player": "Mackenzie Blackwood",
                "team": "COL",
                "sa": 31,
                "ga": 4,
                "xga": 3.40,
            },
        ],
    },
    {
        "game_id": "2025020713",
        "away": "FLA",
        "home": "CAR",
        "matchup": "FLA@CAR",
        "away_goals": 2,
        "home_goals": 3,
        "skater_lines": [
            {
                "player": "Sebastian Aho",
                "team": "CAR",
                "g": 1,
                "a": 1,
                "sog": 5,
                "xg": 0.94,
                "cf_pct": 55.4,
            },
            {
                "player": "Seth Jarvis",
                "team": "CAR",
                "g": 1,
                "a": 0,
                "sog": 4,
                "xg": 0.78,
                "cf_pct": 54.0,
            },
            {
                "player": "Aleksander Barkov",
                "team": "FLA",
                "g": 1,
                "a": 1,
                "sog": 3,
                "xg": 0.81,
                "cf_pct": 52.7,
            },
            {
                "player": "Sam Reinhart",
                "team": "FLA",
                "g": 1,
                "a": 0,
                "sog": 4,
                "xg": 0.72,
                "cf_pct": 50.3,
            },
        ],
        "goalie_lines": [
            {
                "player": "Pyotr Kochetkov",
                "team": "CAR",
                "sa": 29,
                "ga": 2,
                "xga": 3.12,
            },
            {
                "player": "Sergei Bobrovsky",
                "team": "FLA",
                "sa": 32,
                "ga": 3,
                "xga": 2.95,
            },
        ],
    },
    {
        "game_id": "2025020714",
        "away": "TOR",
        "home": "DAL",
        "matchup": "TOR@DAL",
        "away_goals": 3,
        "home_goals": 5,
        "skater_lines": [
            {
                "player": "Jason Robertson",
                "team": "DAL",
                "g": 2,
                "a": 1,
                "sog": 6,
                "xg": 1.29,
                "cf_pct": 57.9,
            },
            {
                "player": "Roope Hintz",
                "team": "DAL",
                "g": 1,
                "a": 2,
                "sog": 4,
                "xg": 0.88,
                "cf_pct": 56.1,
            },
            {
                "player": "Auston Matthews",
                "team": "TOR",
                "g": 2,
                "a": 0,
                "sog": 7,
                "xg": 1.51,
                "cf_pct": 53.6,
            },
            {
                "player": "William Nylander",
                "team": "TOR",
                "g": 1,
                "a": 1,
                "sog": 5,
                "xg": 0.91,
                "cf_pct": 52.4,
            },
        ],
        "goalie_lines": [
            {"player": "Jake Oettinger", "team": "DAL", "sa": 34, "ga": 3, "xga": 3.84},
            {"player": "Joseph Woll", "team": "TOR", "sa": 30, "ga": 5, "xga": 3.92},
        ],
    },
]

_BY_GAME_ID: dict[str, dict[str, Any]] = {g["game_id"]: g for g in _SLATE}


# ---------------------------------------------------------------------------
# Pipeline Tasks
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class FetchTeamRosters(Task):
    """Fetch season team rosters (cached once per season)."""

    season: str = "2025-26"
    data_dir: str = "/tmp/gooigi_hockey"
    step_delay: float = param(default=0.05, significant=False)
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(version="1", resources={"stats_api": 1})
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.data_dir}/rosters_{self.season}.json")

    def run(self) -> None:
        self.set_status_message(f"Fetching {self.season} rosters")
        self.set_progress_percentage(40.0)
        if self.step_delay > 0:
            time.sleep(self.step_delay)
        self.output().write_json({"season": self.season, "teams": _ROSTERS})
        self.set_progress_percentage(100.0)


@dataclass(frozen=True)
class FetchGameSchedule(Task):
    """Fetch the nightly slate of completed games for a date."""

    game_date: datetime.date
    data_dir: str = "/tmp/gooigi_hockey"
    step_delay: float = param(default=0.05, significant=False)
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(version="1", resources={"stats_api": 1})
    )

    def output(self) -> LocalTarget:
        return LocalTarget(
            f"{self.data_dir}/schedule_{self.game_date.isoformat()}.json"
        )

    def run(self) -> None:
        self.set_status_message(f"Loading slate for {self.game_date.isoformat()}")
        self.set_progress_percentage(50.0)
        if self.step_delay > 0:
            time.sleep(self.step_delay)
        games = [
            {
                "game_id": g["game_id"],
                "matchup": g["matchup"],
                "away": g["away"],
                "home": g["home"],
                "away_goals": g["away_goals"],
                "home_goals": g["home_goals"],
            }
            for g in _SLATE
        ]
        self.output().write_json(
            {"game_date": self.game_date.isoformat(), "games": games}
        )
        self.set_progress_percentage(100.0)


@dataclass(frozen=True)
class FetchBoxScore(Task):
    """Ingest play-by-play & shot events for a single game with period checkpoints."""

    game_id: str
    matchup: str
    data_dir: str = "/tmp/gooigi_hockey"
    step_delay: float = param(default=0.05, significant=False)
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            version="1",
            resources={"stats_api": 1},
            max_attempts=3,
            heartbeat_timeout_seconds=10,
        )
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.data_dir}/boxscore_{self.game_id}.json")

    def run(self) -> None:
        game = _BY_GAME_ID[self.game_id]
        last_period: int = self.get_last_checkpoint(default=0)
        for period in range(last_period + 1, 4):
            self.set_status_message(f"{self.matchup}: ingesting period {period}/3")
            self.set_progress_percentage(round((period / 3) * 100.0, 1))
            self.set_checkpoint(period)
            if self.step_delay > 0:
                time.sleep(self.step_delay)
        self.output().write_json(game)


@dataclass(frozen=True)
class ComputeSkaterXG(Task):
    """Compute skater Expected Goals (xG) & Corsi For % across all nightly games."""

    game_date: datetime.date
    season: str = "2025-26"
    data_dir: str = "/tmp/gooigi_hockey"
    step_delay: float = param(default=0.05, significant=False)
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            version="2",  # Bumping xG model version cascades to PublishNightlyReport
            resources={"analytics_db": 1},
        )
    )

    def requires(self) -> dict[str, Task]:
        return {
            "schedule": FetchGameSchedule(
                game_date=self.game_date,
                data_dir=self.data_dir,
                step_delay=self.step_delay,
            ),
            "rosters": FetchTeamRosters(
                season=self.season,
                data_dir=self.data_dir,
                step_delay=self.step_delay,
            ),
        }

    def output(self) -> LocalTarget:
        return LocalTarget(
            f"{self.data_dir}/skater_xg_{self.game_date.isoformat()}.json"
        )

    def run(self) -> Generator[list[Task], list[LocalTarget], None]:
        schedule = self.input()["schedule"].read_json()
        games = schedule["games"]
        self.set_status_message(f"Yielding {len(games)} box scores for xG model")
        box_targets = yield [
            FetchBoxScore(
                game_id=g["game_id"],
                matchup=g["matchup"],
                data_dir=self.data_dir,
                step_delay=self.step_delay,
            )
            for g in games
        ]

        self.set_status_message("Scoring skater xG & Corsi For %")
        self.set_progress_percentage(60.0)
        if self.step_delay > 0:
            time.sleep(self.step_delay)

        skaters: list[dict[str, Any]] = []
        for target in box_targets:
            box = target.read_json()
            for row in box["skater_lines"]:
                skaters.append(
                    {
                        **row,
                        "pts": row["g"] + row["a"],
                        "g_above_exp": round(row["g"] - row["xg"], 2),
                    }
                )
        skaters.sort(key=lambda r: r["xg"], reverse=True)
        self.output().write_json(
            {
                "game_date": self.game_date.isoformat(),
                "model_version": self.config.version,
                "leaders": skaters,
            }
        )
        self.set_progress_percentage(100.0)


@dataclass(frozen=True)
class ComputeGoalieMetrics(Task):
    """Compute goalie Save % and Goals Saved Above Expected (GSAx)."""

    game_date: datetime.date
    season: str = "2025-26"
    data_dir: str = "/tmp/gooigi_hockey"
    step_delay: float = param(default=0.05, significant=False)
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            version="1",
            resources={"analytics_db": 1},
        )
    )

    def requires(self) -> dict[str, Task]:
        return {
            "schedule": FetchGameSchedule(
                game_date=self.game_date,
                data_dir=self.data_dir,
                step_delay=self.step_delay,
            ),
            "rosters": FetchTeamRosters(
                season=self.season,
                data_dir=self.data_dir,
                step_delay=self.step_delay,
            ),
        }

    def output(self) -> LocalTarget:
        return LocalTarget(
            f"{self.data_dir}/goalie_gsax_{self.game_date.isoformat()}.json"
        )

    def run(self) -> Generator[list[Task], list[LocalTarget], None]:
        schedule = self.input()["schedule"].read_json()
        games = schedule["games"]
        # Yields the same FetchBoxScore tasks as ComputeSkaterXG — automatically deduplicated!
        box_targets = yield [
            FetchBoxScore(
                game_id=g["game_id"],
                matchup=g["matchup"],
                data_dir=self.data_dir,
                step_delay=self.step_delay,
            )
            for g in games
        ]

        self.set_status_message("Computing goalie GSAx & SV%")
        self.set_progress_percentage(65.0)
        if self.step_delay > 0:
            time.sleep(self.step_delay)

        goalies: list[dict[str, Any]] = []
        for target in box_targets:
            box = target.read_json()
            for row in box["goalie_lines"]:
                saves = row["sa"] - row["ga"]
                goalies.append(
                    {
                        **row,
                        "sv_pct": round(saves / row["sa"], 3),
                        "gsax": round(row["xga"] - row["ga"], 2),
                    }
                )
        goalies.sort(key=lambda r: r["gsax"], reverse=True)
        self.output().write_json(
            {"game_date": self.game_date.isoformat(), "goalies": goalies}
        )
        self.set_progress_percentage(100.0)


@dataclass(frozen=True)
class BuildStandingsSnapshot(Task):
    """Aggregate nightly game results into a division standings snapshot."""

    game_date: datetime.date
    season: str = "2025-26"
    data_dir: str = "/tmp/gooigi_hockey"
    step_delay: float = param(default=0.05, significant=False)
    config: TaskConfig = field(default_factory=lambda: TaskConfig(version="1"))

    def requires(self) -> dict[str, Task]:
        return {
            "schedule": FetchGameSchedule(
                game_date=self.game_date,
                data_dir=self.data_dir,
                step_delay=self.step_delay,
            ),
            "rosters": FetchTeamRosters(
                season=self.season,
                data_dir=self.data_dir,
                step_delay=self.step_delay,
            ),
        }

    def output(self) -> LocalTarget:
        return LocalTarget(
            f"{self.data_dir}/standings_{self.game_date.isoformat()}.json"
        )

    def run(self) -> None:
        schedule = self.input()["schedule"].read_json()
        rosters = self.input()["rosters"].read_json()["teams"]
        self.set_status_message("Updating standings table")
        if self.step_delay > 0:
            time.sleep(self.step_delay)

        results = []
        for g in schedule["games"]:
            winner = g["away"] if g["away_goals"] > g["home_goals"] else g["home"]
            results.append(
                {
                    "matchup": g["matchup"],
                    "score": f"{g['away']} {g['away_goals']} - {g['home']} {g['home_goals']}",
                    "winner": rosters[winner]["name"],
                }
            )
        self.output().write_json(
            {
                "season": self.season,
                "game_date": self.game_date.isoformat(),
                "finals": results,
            }
        )


@dataclass(frozen=True)
class SyncEdgeTrackingFeed(Task):
    """Optional upstream puck-tracking feed (can simulate a 503 outage for demos)."""

    game_date: datetime.date
    data_dir: str = "/tmp/gooigi_hockey"
    simulate_outage: bool = param(default=False, significant=False)
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            max_attempts=1,
            non_retryable_error_types=["ConnectionError"],
        )
    )

    def output(self) -> LocalTarget:
        return LocalTarget(
            f"{self.data_dir}/edge_tracking_{self.game_date.isoformat()}.json"
        )

    def run(self) -> None:
        if self.simulate_outage:
            raise ConnectionError(
                f"NHL Edge puck-tracking API returned HTTP 503 for {self.game_date.isoformat()}"
            )
        self.output().write_json(
            {"game_date": self.game_date.isoformat(), "tracking_events": 4812}
        )


@dataclass(frozen=True)
class PublishNightlyReport(Task):
    """Root task publishing the nightly hockey analytics report."""

    game_date: datetime.date
    season: str = "2025-26"
    data_dir: str = "/tmp/gooigi_hockey"
    step_delay: float = param(default=0.05, significant=False)
    simulate_outage: bool = param(default=False, significant=False)
    config: TaskConfig = field(default_factory=lambda: TaskConfig(version="1"))

    def requires(self) -> dict[str, Task]:
        deps: dict[str, Task] = {
            "skaters": ComputeSkaterXG(
                game_date=self.game_date,
                season=self.season,
                data_dir=self.data_dir,
                step_delay=self.step_delay,
            ),
            "goalies": ComputeGoalieMetrics(
                game_date=self.game_date,
                season=self.season,
                data_dir=self.data_dir,
                step_delay=self.step_delay,
            ),
            "standings": BuildStandingsSnapshot(
                game_date=self.game_date,
                season=self.season,
                data_dir=self.data_dir,
                step_delay=self.step_delay,
            ),
        }
        if self.simulate_outage:
            deps["edge_tracking"] = SyncEdgeTrackingFeed(
                game_date=self.game_date,
                data_dir=self.data_dir,
                simulate_outage=True,
            )
        return deps

    def output(self) -> LocalTarget:
        return LocalTarget(
            f"{self.data_dir}/nightly_report_{self.game_date.isoformat()}.json"
        )

    def run(self) -> None:
        inputs = self.input()
        skaters = inputs["skaters"].read_json()
        goalies = inputs["goalies"].read_json()
        standings = inputs["standings"].read_json()

        self.set_status_message("Publishing nightly hockey report")
        if self.step_delay > 0:
            time.sleep(self.step_delay)

        report = {
            "game_date": self.game_date.isoformat(),
            "season": self.season,
            "top_skater_xg": skaters["leaders"][:3],
            "top_goalie_gsax": goalies["goalies"][:3],
            "finals": standings["finals"],
        }
        self.output().write_json(report)
        self.set_progress_percentage(100.0)


# ---------------------------------------------------------------------------
# CLI runner
# ---------------------------------------------------------------------------


async def _run(
    client: Client,
    *,
    game_date: datetime.date,
    data_dir: str,
    step_delay: float,
    task_queue: str,
    resource_manager_id: str,
    include_failure: bool,
) -> None:
    async with create_worker(client, task_queue=task_queue):
        await ensure_resource_manager(
            client,
            capacity={"stats_api": 2, "analytics_db": 1},
            workflow_id=resource_manager_id,
            task_queue=task_queue,
            sync_capacity=True,
        )

        root = PublishNightlyReport(
            game_date=game_date,
            data_dir=data_dir,
            step_delay=step_delay,
        )
        print(f"\n=== 1. Running PublishNightlyReport({game_date.isoformat()}) ===")
        summary = await run_task(
            client,
            root,
            task_queue=task_queue,
            resource_manager_id=resource_manager_id,
        )
        print(summary.format_ascii())
        report = root.output().read_json()
        top_skater = report["top_skater_xg"][0]
        top_goalie = report["top_goalie_gsax"][0]
        print(
            f"Top xG:   {top_skater['player']} ({top_skater['team']}) "
            f"— {top_skater['xg']} xG, {top_skater['g']}G {top_skater['a']}A"
        )
        print(
            f"Top GSAx: {top_goalie['player']} ({top_goalie['team']}) "
            f"— +{top_goalie['gsax']} GSAx ({top_goalie['sv_pct']:.3f} SV%)"
        )

        print("\n=== 2. Idempotent re-run (all targets ALREADY_DONE) ===")
        summary_cached = await run_task(
            client,
            root,
            task_queue=task_queue,
            resource_manager_id=resource_manager_id,
        )
        print(summary_cached.format_ascii())

        if include_failure:
            print("\n=== 3. Simulated upstream Edge tracking outage ===")
            broken = PublishNightlyReport(
                game_date=game_date + datetime.timedelta(days=1),
                data_dir=data_dir,
                step_delay=step_delay,
                simulate_outage=True,
            )
            try:
                await run_task(
                    client,
                    broken,
                    task_queue=task_queue,
                    resource_manager_id=resource_manager_id,
                )
            except WorkflowFailureError as err:
                failed_summary = extract_summary_from_error(err)
                if failed_summary is not None:
                    print(failed_summary.format_ascii())


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the Ice Hockey Analytics Gooigi example pipeline."
    )
    parser.add_argument("--target-host", default=None)
    parser.add_argument("--namespace", default="default")
    parser.add_argument("--task-queue", default="default")
    parser.add_argument("--resource-manager-id", default=DEFAULT_RESOURCE_MANAGER_ID)
    parser.add_argument("--game-date", default="2026-01-15")
    parser.add_argument("--data-dir", default=None)
    parser.add_argument("--delay", type=float, default=0.05)
    parser.add_argument("--include-failure", action="store_true")
    return parser.parse_args()


async def main() -> None:
    args = _parse_args()
    game_date = datetime.date.fromisoformat(args.game_date)
    with tempfile.TemporaryDirectory(prefix="gooigi_hockey_") as tmp:
        data_dir = args.data_dir or str(Path(tmp))
        if args.target_host:
            client = await Client.connect(args.target_host, namespace=args.namespace)
            await _run(
                client,
                game_date=game_date,
                data_dir=data_dir,
                step_delay=args.delay,
                task_queue=args.task_queue,
                resource_manager_id=args.resource_manager_id,
                include_failure=args.include_failure,
            )
        else:
            async with await WorkflowEnvironment.start_local() as env:
                await _run(
                    env.client,
                    game_date=game_date,
                    data_dir=data_dir,
                    step_delay=args.delay,
                    task_queue=args.task_queue,
                    resource_manager_id=args.resource_manager_id,
                    include_failure=args.include_failure,
                )


if __name__ == "__main__":
    asyncio.run(main())
