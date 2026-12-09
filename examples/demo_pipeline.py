"""End-to-end Temporal-Luigi demo showcasing:

1. Diamond DAG execution with automatic deduplication & idempotent re-run.
2. Dynamic ``yield`` dependencies discovered at runtime via Workflow Updates.
3. Global logical resources (``{"db": 2}``) enforced by ``ResourceManagerWorkflow``.
4. Fault isolation & Luigi's nostalgic ASCII execution summary box.
5. Per-task retries + checkpoint resumption from Temporal Heartbeat details.
6. Cascading Merkle-hashed target versioning (invalidating only affected branches).

Run directly with zero external infrastructure (ephemeral local server)::

    uv run python examples/demo_pipeline.py

Or connect to an existing Temporal server (e.g. ``temporal server start-dev``)
so you can inspect every workflow, update, signal, and query in the Web UI::

    uv run python examples/demo_pipeline.py --target-host localhost:7233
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

from temporalio.client import Client, WorkflowFailureError
from temporalio.testing import WorkflowEnvironment

from temporal_luigi import (
    DEFAULT_RESOURCE_MANAGER_ID,
    LocalTarget,
    LuigiTask,
    TaskConfig,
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
    date: datetime.date
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/raw_{self.date.isoformat()}.txt")

    def run(self) -> None:
        self.output().write_text(f"raw-events-{self.date.isoformat()}\n")


@dataclass(frozen=True)
class EnrichOrders(LuigiTask):
    date: datetime.date
    work_dir: str
    config = TaskConfig(resources={"db": 1})

    def requires(self) -> LuigiTask:
        return ExtractRawData(date=self.date, work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/orders_{self.date.isoformat()}.txt")

    def run(self) -> None:
        raw = self.input().read_text()
        self.set_status_message("Enriching orders")
        self.set_progress_percentage(50.0)
        time.sleep(0.05)
        self.output().write_text(f"orders({raw.strip()})\n")
        self.set_progress_percentage(100.0)


@dataclass(frozen=True)
class EnrichUsers(LuigiTask):
    date: datetime.date
    work_dir: str
    config = TaskConfig(resources={"db": 1})

    def requires(self) -> LuigiTask:
        return ExtractRawData(date=self.date, work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/users_{self.date.isoformat()}.txt")

    def run(self) -> None:
        raw = self.input().read_text()
        self.set_status_message("Enriching users")
        self.set_progress_percentage(50.0)
        time.sleep(0.05)
        self.output().write_text(f"users({raw.strip()})\n")
        self.set_progress_percentage(100.0)


@dataclass(frozen=True)
class DailyReport(LuigiTask):
    date: datetime.date
    work_dir: str

    def requires(self) -> dict[str, LuigiTask]:
        return {
            "orders": EnrichOrders(date=self.date, work_dir=self.work_dir),
            "users": EnrichUsers(date=self.date, work_dir=self.work_dir),
        }

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/daily_report_{self.date.isoformat()}.txt")

    def run(self) -> None:
        inputs = self.input()
        orders = inputs["orders"].read_text()
        users = inputs["users"].read_text()
        self.output().write_text(f"report:\n{orders}{users}")


# ---------------------------------------------------------------------------
# 2. Dynamic `yield` Dependencies
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ProcessPartition(LuigiTask):
    partition: str
    work_dir: str
    config = TaskConfig(resources={"db": 1})

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/partition_{self.partition}.txt")

    def run(self) -> None:
        time.sleep(0.05)
        self.output().write_text(f"processed:{self.partition}\n")


@dataclass(frozen=True)
class DynamicPartitionRollup(LuigiTask):
    date: datetime.date
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/rollup_{self.date.isoformat()}.txt")

    def run(self) -> Generator[list[LuigiTask], list[LocalTarget], None]:
        # Discover partitions dynamically at runtime and yield them to Temporal!
        discovered = ["us-east", "eu-west", "ap-south"]
        self.set_status_message(f"Waiting for {len(discovered)} dynamic partitions")
        partition_outputs = yield [
            ProcessPartition(partition=p, work_dir=self.work_dir) for p in discovered
        ]

        self.set_status_message("Combining partition outputs")
        combined = "".join(target.read_text() for target in partition_outputs)
        self.output().write_text(combined)
        self.set_progress_percentage(100.0)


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


# ---------------------------------------------------------------------------
# 4. Per-Task Retries + Checkpoint / Resume from Temporal Heartbeats
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class ResumableBatchJob(LuigiTask):
    total_items: int
    work_dir: str
    config = TaskConfig(
        max_attempts=3,
        retry_initial_interval_seconds=0.05,
        heartbeat_timeout_seconds=2,
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/resumable_batch.json")

    def run(self) -> None:
        processed: list[int] = list(self.get_last_checkpoint(default=[]))
        resumed_from = len(processed)

        for idx in range(resumed_from, self.total_items):
            processed.append(idx)
            self.set_status_message(
                f"Processed item {len(processed)}/{self.total_items}"
            )
            self.set_progress_percentage((len(processed) / self.total_items) * 100.0)
            self.set_checkpoint(list(processed))
            if resumed_from == 0 and len(processed) == 2:
                time.sleep(0.15)
                raise RuntimeError("Transient worker crash after item 2!")

        self.output().write_json({"processed": processed, "resumed_from": resumed_from})


# ---------------------------------------------------------------------------
# 5. Cascading Merkle-Hashed Target Versioning
# ---------------------------------------------------------------------------

_SCHEMA_VERSION = "1"


@dataclass(frozen=True)
class VersionedExtract(LuigiTask):
    work_dir: str
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(version=_SCHEMA_VERSION)
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/ver_extract.json")

    def run(self) -> None:
        self.output().write_json({"schema": self.config.version})


@dataclass(frozen=True)
class StableReference(LuigiTask):
    work_dir: str
    config = TaskConfig(version="1")

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/ver_reference.json")

    def run(self) -> None:
        self.output().write_json({"ref": "v1"})


@dataclass(frozen=True)
class VersionedSummary(LuigiTask):
    work_dir: str
    config = TaskConfig(version="1")

    def requires(self) -> dict[str, LuigiTask]:
        return {
            "extract": VersionedExtract(work_dir=self.work_dir),
            "reference": StableReference(work_dir=self.work_dir),
        }

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/ver_summary.json")

    def run(self) -> None:
        inputs = self.input()
        self.output().write_json(
            {
                "extract_schema": inputs["extract"].read_json()["schema"],
                "ref": inputs["reference"].read_json()["ref"],
            }
        )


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
            DailyReport(date=datetime.date(2026, 1, 15), work_dir=work_dir),
            task_queue=task_queue,
            resource_manager_id=resource_manager_id,
        )
        print(summary1.format_ascii())

        print("\n--- Demo 1b: Diamond DAG (idempotent re-run) ---")
        summary1b = await run_task(
            client,
            DailyReport(date=datetime.date(2026, 1, 15), work_dir=work_dir),
            task_queue=task_queue,
            resource_manager_id=resource_manager_id,
        )
        print(summary1b.format_ascii())

        print("\n--- Demo 2: Dynamic yield + logical resources ---")
        summary2 = await run_task(
            client,
            DynamicPartitionRollup(date=datetime.date(2026, 1, 15), work_dir=work_dir),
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

        print("\n--- Demo 4: Per-task retries + checkpoint resume ---")
        batch_task = ResumableBatchJob(total_items=5, work_dir=work_dir)
        summary4 = await run_task(client, batch_task, task_queue=task_queue)
        print(summary4.format_ascii())
        print(f"Batch output: {batch_task.output().read_json()}")

        print(
            "\n--- Demo 5: Cascading target versioning (v1 -> bump extract to v2) ---"
        )
        global _SCHEMA_VERSION
        _SCHEMA_VERSION = "1"
        ver_root = VersionedSummary(work_dir=work_dir)
        summary5a = await run_task(client, ver_root, task_queue=task_queue)
        print("Initial v1 run:")
        print(summary5a.format_ascii())

        _SCHEMA_VERSION = "2"
        summary5b = await run_task(client, ver_root, task_queue=task_queue)
        print(
            "After bumping VersionedExtract to v2 (StableReference stays ALREADY_DONE):"
        )
        print(summary5b.format_ascii())
        print(f"Versioned output: {ver_root.output().read_json()}")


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
