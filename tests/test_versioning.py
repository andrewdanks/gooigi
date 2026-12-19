"""Tests for cascading Merkle-hashed target versioning (Option B)."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
import threading
import uuid

from temporalio.testing import WorkflowEnvironment

from gooigi import (
    LocalTarget,
    Task,
    TaskConfig,
    TaskSpec,
    TaskStatus,
    create_worker,
    run_task,
)

_LOCK = threading.Lock()
_RUNS: dict[str, int] = {}
_EXTRACT_VERSION: dict[str, str] = {}


def _bump_run(key: str) -> None:
    with _LOCK:
        _RUNS[key] = _RUNS.get(key, 0) + 1


@dataclass(frozen=True)
class VersionedExtract(Task):
    work_dir: str
    run_key: str
    config: TaskConfig = field(default_factory=lambda: TaskConfig(version="1"))

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/extract.json")

    def run(self) -> None:
        _bump_run(f"{self.run_key}:extract")
        self.output().write_json({"extract_v": self.config.version})


@dataclass(frozen=True)
class VersionedTransform(Task):
    work_dir: str
    run_key: str
    config = TaskConfig(version="1")

    def requires(self) -> Task:
        return VersionedExtract(
            work_dir=self.work_dir,
            run_key=self.run_key,
            config=TaskConfig(version=_EXTRACT_VERSION.get(self.run_key, "1")),
        )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/transform.json")

    def run(self) -> None:
        _bump_run(f"{self.run_key}:transform")
        upstream = self.input().read_json()
        self.output().write_json({"transformed_from": upstream["extract_v"]})


@dataclass(frozen=True)
class UntouchedReference(Task):
    work_dir: str
    run_key: str
    config = TaskConfig(version="1")

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/reference.json")

    def run(self) -> None:
        _bump_run(f"{self.run_key}:reference")
        self.output().write_json({"ref": "stable"})


@dataclass(frozen=True)
class VersionedReport(Task):
    work_dir: str
    run_key: str
    config = TaskConfig(version="1")

    def requires(self) -> dict[str, Task]:
        return {
            "transform": VersionedTransform(
                work_dir=self.work_dir, run_key=self.run_key
            ),
            "reference": UntouchedReference(
                work_dir=self.work_dir, run_key=self.run_key
            ),
        }

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/report.json")

    def run(self) -> None:
        _bump_run(f"{self.run_key}:report")
        inputs = self.input()
        self.output().write_json(
            {
                "from": inputs["transform"].read_json()["transformed_from"],
                "ref": inputs["reference"].read_json()["ref"],
            }
        )


async def test_cascading_merkle_version_invalidates_only_affected_branch(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ver-q-{run_key}"
    work_dir = str(tmp_path)
    _EXTRACT_VERSION[run_key] = "1"

    report = VersionedReport(work_dir=work_dir, run_key=run_key)
    ref = UntouchedReference(work_dir=work_dir, run_key=run_key)
    transform = VersionedTransform(work_dir=work_dir, run_key=run_key)
    extract = VersionedExtract(work_dir=work_dir, run_key=run_key)

    async with create_worker(temporal_env.client, task_queue=queue):
        # Run 1 (extract v1): all 4 tasks execute and stamp their Merkle versions.
        s1 = await run_task(temporal_env.client, report, task_queue=queue)
        assert s1.succeeded()
        assert report.output().read_json() == {"from": "1", "ref": "stable"}
        assert _RUNS[f"{run_key}:extract"] == 1
        assert _RUNS[f"{run_key}:transform"] == 1
        assert _RUNS[f"{run_key}:reference"] == 1
        assert _RUNS[f"{run_key}:report"] == 1

        # Run 2 (no version changes): root matches Merkle hash -> ALREADY_DONE!
        s2 = await run_task(temporal_env.client, report, task_queue=queue)
        assert s2.succeeded()
        assert (
            s2.outcomes[TaskSpec.from_task(report).task_id()].status
            == TaskStatus.ALREADY_DONE
        )
        assert _RUNS[f"{run_key}:report"] == 1

        # Run 3: Bump ONLY VersionedExtract to v2!
        # Extract, Transform, and Report must cascade-recompute;
        # UntouchedReference must stay ALREADY_DONE!
        _EXTRACT_VERSION[run_key] = "2"
        s3 = await run_task(temporal_env.client, report, task_queue=queue)
        assert s3.succeeded()
        assert report.output().read_json() == {"from": "2", "ref": "stable"}

        assert (
            s3.outcomes[TaskSpec.from_task(extract).task_id()].status
            == TaskStatus.SUCCEEDED
        )
        assert (
            s3.outcomes[TaskSpec.from_task(transform).task_id()].status
            == TaskStatus.SUCCEEDED
        )
        assert (
            s3.outcomes[TaskSpec.from_task(report).task_id()].status
            == TaskStatus.SUCCEEDED
        )
        assert (
            s3.outcomes[TaskSpec.from_task(ref).task_id()].status
            == TaskStatus.ALREADY_DONE
        )
        assert _RUNS[f"{run_key}:extract"] == 2
        assert _RUNS[f"{run_key}:transform"] == 2
        assert _RUNS[f"{run_key}:report"] == 2
        assert _RUNS[f"{run_key}:reference"] == 1

        # Run 4 (re-run at v2): root is ALREADY_DONE again!
        s4 = await run_task(temporal_env.client, report, task_queue=queue)
        assert s4.succeeded()
        assert (
            s4.outcomes[TaskSpec.from_task(report).task_id()].status
            == TaskStatus.ALREADY_DONE
        )
        assert _RUNS[f"{run_key}:report"] == 2


@dataclass(frozen=True)
class MiddleUnversioned(Task):
    work_dir: str
    run_key: str

    def requires(self) -> Task:
        return VersionedExtract(
            work_dir=self.work_dir,
            run_key=self.run_key,
            config=TaskConfig(version=_EXTRACT_VERSION.get(self.run_key, "1")),
        )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/mid.json")

    def run(self) -> None:
        _bump_run(f"{self.run_key}:mid")
        self.output().write_json(self.input().read_json())


@dataclass(frozen=True)
class DownstreamOfUnversioned(Task):
    work_dir: str
    run_key: str
    config = TaskConfig(version="1")

    def requires(self) -> Task:
        return MiddleUnversioned(work_dir=self.work_dir, run_key=self.run_key)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/down.json")

    def run(self) -> None:
        _bump_run(f"{self.run_key}:down")
        self.output().write_json({"down_v": self.input().read_json()["extract_v"]})


async def test_version_bump_propagates_through_unversioned_intermediate(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"unver-prop-q-{run_key}"
    _EXTRACT_VERSION[run_key] = "1"
    down = DownstreamOfUnversioned(work_dir=str(tmp_path), run_key=run_key)

    async with create_worker(temporal_env.client, task_queue=queue):
        s1 = await run_task(temporal_env.client, down, task_queue=queue)
        assert s1.succeeded()
        assert down.output().read_json() == {"down_v": "1"}

        _EXTRACT_VERSION[run_key] = "2"
        s2 = await run_task(temporal_env.client, down, task_queue=queue)
        assert s2.succeeded()
        assert _RUNS[f"{run_key}:extract"] == 2
        assert _RUNS[f"{run_key}:down"] == 2
        assert (
            s2.outcomes[TaskSpec.from_task(down).task_id()].status
            == TaskStatus.SUCCEEDED
        )
