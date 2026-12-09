"""End-to-end Temporal-Luigi demo showcasing:

1. Diamond DAG execution with automatic deduplication & idempotent re-run.
2. Dynamic ``yield`` dependencies discovered at runtime via Workflow Updates.
3. Global logical resources (``{"db": 2}``) enforced by ``ResourceManagerWorkflow``.
4. Fault isolation & Luigi's nostalgic ASCII execution summary box.

Run directly with zero external infrastructure (ephemeral local server)::

    uv run python examples/demo_pipeline.py

Or connect to an existing Temporal server (e.g. ``temporal server start-dev``)
so you can inspect every workflow, update, signal, and query in the Web UI::

    uv run python examples/demo_pipeline.py --target-host localhost:7233
"""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Generator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
import tempfile
import time

from temporalio.client import Client, WorkflowFailureError
from temporalio.testing import WorkflowEnvironment

from temporal_luigi import (
    DEFAULT_RESOURCE_MANAGER_ID,
    LocalTarget,
    LuigiTask,
    create_worker,
    ensure_resource_manager,
    extract_summary_from_error,
    run_task,
)

# ---------------------------------------------------------------------------
# 1. Diamond DAG + Logical Resources
#    DailyReport -> [EnrichOrders, EnrichUsers] -> ExtractRawData
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ExtractRawData(LuigiTask):
    date: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/raw_{self.date}.txt")

    def run(self) -> None:
        self.output().write_text(f"raw-events-{self.date}\n")


@dataclass(frozen=True)
class EnrichOrders(LuigiTask):
    date: str
    work_dir: str
    resources: dict[str, int] = field(default_factory=lambda: {"db": 1})

    def requires(self) -> LuigiTask:
        return ExtractRawData(date=self.date, work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/orders_{self.date}.txt")

    def run(self) -> None:
        raw = (
            ExtractRawData(date=self.date, work_dir=self.work_dir).output().read_text()
        )
        time.sleep(0.05)
        self.output().write_text(f"orders({raw.strip()})\n")


@dataclass(frozen=True)
class EnrichUsers(LuigiTask):
    date: str
    work_dir: str
    resources: dict[str, int] = field(default_factory=lambda: {"db": 1})

    def requires(self) -> LuigiTask:
        return ExtractRawData(date=self.date, work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/users_{self.date}.txt")

    def run(self) -> None:
        raw = (
            ExtractRawData(date=self.date, work_dir=self.work_dir).output().read_text()
        )
        time.sleep(0.05)
        self.output().write_text(f"users({raw.strip()})\n")


@dataclass(frozen=True)
class DailyReport(LuigiTask):
    date: str
    work_dir: str

    def requires(self) -> list[LuigiTask]:
        return [
            EnrichOrders(date=self.date, work_dir=self.work_dir),
            EnrichUsers(date=self.date, work_dir=self.work_dir),
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/daily_report_{self.date}.txt")

    def run(self) -> None:
        orders = (
            EnrichOrders(date=self.date, work_dir=self.work_dir).output().read_text()
        )
        users = EnrichUsers(date=self.date, work_dir=self.work_dir).output().read_text()
        self.output().write_text(f"report:\n{orders}{users}")


# ---------------------------------------------------------------------------
# 2. Dynamic `yield` Dependencies
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ProcessPartition(LuigiTask):
    partition: str
    work_dir: str
    resources: dict[str, int] = field(default_factory=lambda: {"db": 1})

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/partition_{self.partition}.txt")

    def run(self) -> None:
        time.sleep(0.05)
        self.output().write_text(f"processed:{self.partition}\n")


@dataclass(frozen=True)
class DynamicPartitionRollup(LuigiTask):
    date: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/rollup_{self.date}.txt")

    def run(self) -> Generator[Sequence[LuigiTask], None, None]:
        # Discover partitions dynamically at runtime and yield them to Temporal!
        discovered = ["us-east", "eu-west", "ap-south"]
        partition_tasks = [
            ProcessPartition(partition=p, work_dir=self.work_dir) for p in discovered
        ]
        yield partition_tasks

        combined = "".join(t.output().read_text() for t in partition_tasks)
        self.output().write_text(combined)


# ---------------------------------------------------------------------------
# 3. Partial Failure Demo
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class HealthyBranch(LuigiTask):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/healthy.txt")

    def run(self) -> None:
        self.output().write_text("ok\n")


@dataclass(frozen=True)
class BrokenBranch(LuigiTask):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/broken.txt")

    def run(self) -> None:
        raise RuntimeError("Upstream warehouse connection timed out")


@dataclass(frozen=True)
class FinalDashboard(LuigiTask):
    work_dir: str

    def requires(self) -> list[LuigiTask]:
        return [
            HealthyBranch(work_dir=self.work_dir),
            BrokenBranch(work_dir=self.work_dir),
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/dashboard.txt")

    def run(self) -> None:
        self.output().write_text("dashboard\n")


async def _run_demos(
    client: Client,
    *,
    work_dir: str,
    task_queue: str,
    resource_manager_id: str,
) -> None:
    async with create_worker(client, task_queue=task_queue):
        await ensure_resource_manager(
            client,
            capacity={"db": 2},
            workflow_id=resource_manager_id,
            task_queue=task_queue,
        )

        print("\n--- Demo 1: Diamond DAG (first run) ---")
        summary1 = await run_task(
            client,
            DailyReport(date="2026-01-15", work_dir=work_dir),
            task_queue=task_queue,
            resource_manager_id=resource_manager_id,
        )
        print(summary1.format_ascii())

        print("\n--- Demo 1b: Diamond DAG (idempotent re-run) ---")
        summary1b = await run_task(
            client,
            DailyReport(date="2026-01-15", work_dir=work_dir),
            task_queue=task_queue,
            resource_manager_id=resource_manager_id,
        )
        print(summary1b.format_ascii())

        print("\n--- Demo 2: Dynamic yield + logical resources ---")
        summary2 = await run_task(
            client,
            DynamicPartitionRollup(date="2026-01-15", work_dir=work_dir),
            task_queue=task_queue,
            resource_manager_id=resource_manager_id,
        )
        print(summary2.format_ascii())

        print("\n--- Demo 3: Partial failure isolation (fails workflow by default) ---")
        try:
            await run_task(
                client,
                FinalDashboard(work_dir=work_dir),
                task_queue=task_queue,
                resource_manager_id=resource_manager_id,
            )
        except WorkflowFailureError as err:
            summary3 = extract_summary_from_error(err)
            assert summary3 is not None
            print(summary3.format_ascii())


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the Temporal-Luigi demo pipeline."
    )
    parser.add_argument(
        "--target-host",
        default=None,
        help="Temporal server address (e.g. localhost:7233). If omitted, starts an ephemeral local server.",
    )
    parser.add_argument(
        "--namespace",
        default="default",
        help="Temporal namespace when using --target-host (default: default).",
    )
    parser.add_argument(
        "--task-queue",
        default="default",
        help="Temporal task queue (default: default).",
    )
    parser.add_argument(
        "--resource-manager-id",
        default=DEFAULT_RESOURCE_MANAGER_ID,
        help=f"ResourceManagerWorkflow ID (default: {DEFAULT_RESOURCE_MANAGER_ID}).",
    )
    parser.add_argument(
        "--work-dir",
        default=None,
        help="Directory for demo output files (default: temporary directory).",
    )
    return parser.parse_args()


async def main() -> None:
    args = _parse_args()
    with tempfile.TemporaryDirectory(prefix="temporal_luigi_demo_") as tmp:
        work_dir = args.work_dir or str(Path(tmp))
        if args.target_host:
            client = await Client.connect(args.target_host, namespace=args.namespace)
            await _run_demos(
                client,
                work_dir=work_dir,
                task_queue=args.task_queue,
                resource_manager_id=args.resource_manager_id,
            )
        else:
            async with await WorkflowEnvironment.start_local() as env:
                await _run_demos(
                    env.client,
                    work_dir=work_dir,
                    task_queue=args.task_queue,
                    resource_manager_id=args.resource_manager_id,
                )


if __name__ == "__main__":
    asyncio.run(main())
