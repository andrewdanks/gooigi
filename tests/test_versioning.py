"""Tests for ``Task.fingerprint()`` and cascading target invalidation."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any
import uuid

import pytest
from temporalio.testing import WorkflowEnvironment

from gooigi import (
    LocalTarget,
    RunOptions,
    Task,
    TaskStatus,
    WrapperTask,
    create_worker,
    param,
    run_task,
)
from gooigi.spec import TaskSpec

# ---------------------------------------------------------------------------
# Unit tests for Task.fingerprint()
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class LeafExtract(Task):
    work_dir: str
    schema_version: str = "1"
    debug_note: str = param(default="", significant=False)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/extract_{self.fingerprint()}.txt")

    def run(self) -> None:
        self.output().write_text(f"extract:{self.schema_version}")


@dataclass(frozen=True)
class ReferenceData(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/reference_{self.fingerprint()}.txt")

    def run(self) -> None:
        self.output().write_text("reference-static")


@dataclass(frozen=True)
class CleanTransform(Task):
    work_dir: str
    extract_version: str = "1"
    transform_version: str = "1"

    def requires(self) -> Task:
        return LeafExtract(work_dir=self.work_dir, schema_version=self.extract_version)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/clean_{self.fingerprint()}.txt")

    def run(self) -> None:
        raw = self.input().read_text()
        self.output().write_text(f"clean({raw},v={self.transform_version})")


@dataclass(frozen=True)
class FinalReport(Task):
    work_dir: str
    extract_version: str = "1"
    transform_version: str = "1"

    def requires(self) -> dict[str, Task]:
        return {
            "clean": CleanTransform(
                work_dir=self.work_dir,
                extract_version=self.extract_version,
                transform_version=self.transform_version,
            ),
            "ref": ReferenceData(work_dir=self.work_dir),
        }

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/report_{self.fingerprint()}.txt")

    def run(self) -> None:
        inputs = self.input()
        self.output().write_text(
            f"{inputs['clean'].read_text()}+{inputs['ref'].read_text()}"
        )


@dataclass(frozen=True)
class DiamondOrderA(Task):
    work_dir: str

    def requires(self) -> list[Task]:
        return [
            LeafExtract(work_dir=self.work_dir, schema_version="1"),
            ReferenceData(work_dir=self.work_dir),
        ]


@dataclass(frozen=True)
class DiamondOrderB(Task):
    work_dir: str

    def requires(self) -> list[Task]:
        return [
            ReferenceData(work_dir=self.work_dir),
            LeafExtract(work_dir=self.work_dir, schema_version="1"),
        ]


@dataclass(frozen=True)
class DiamondParent(Task):
    work_dir: str
    reverse: bool = False

    def requires(self) -> list[Task]:
        deps: list[Task] = [
            LeafExtract(work_dir=self.work_dir, schema_version="1"),
            ReferenceData(work_dir=self.work_dir),
        ]
        return list(reversed(deps)) if self.reverse else deps


@dataclass(frozen=True)
class CycleA(Task):
    def requires(self) -> Task:
        return CycleB()


@dataclass(frozen=True)
class CycleB(Task):
    def requires(self) -> Task:
        return CycleA()


@dataclass(frozen=True)
class AsyncRequiresTask(Task):
    async def requires(self) -> list[Task]:
        return []


def test_fingerprint_determinism_length_and_insignificant_params() -> None:
    t1 = LeafExtract(work_dir="/tmp/a", schema_version="1", debug_note="run-1")
    t2 = LeafExtract(work_dir="/tmp/a", schema_version="1", debug_note="run-2")
    t3 = LeafExtract(work_dir="/tmp/a", schema_version="2")

    fp1 = t1.fingerprint()
    assert len(fp1) == 12
    assert fp1 == t2.fingerprint()
    assert fp1 != t3.fingerprint()

    fp_full = t1.fingerprint(length=64)
    assert len(fp_full) == 64
    assert fp_full.startswith(fp1)

    with pytest.raises(ValueError, match="between 1 and 64"):
        t1.fingerprint(length=0)
    with pytest.raises(ValueError, match="between 1 and 64"):
        t1.fingerprint(length=65)


def test_fingerprint_cascades_from_upstream_and_ignores_dep_order() -> None:
    r_v1 = FinalReport(work_dir="/tmp/w", extract_version="1", transform_version="1")
    r_v2 = FinalReport(work_dir="/tmp/w", extract_version="2", transform_version="1")
    r_t2 = FinalReport(work_dir="/tmp/w", extract_version="1", transform_version="2")

    # Upstream leaf bump cascades through CleanTransform into FinalReport
    assert r_v1.fingerprint() != r_v2.fingerprint()
    assert r_v1.fingerprint() != r_t2.fingerprint()
    assert r_v2.fingerprint() != r_t2.fingerprint()

    # ReferenceData fingerprint is unaffected by extract_version
    ref_a = ReferenceData(work_dir="/tmp/w")
    ref_b = ReferenceData(work_dir="/tmp/w")
    assert ref_a.fingerprint() == ref_b.fingerprint()

    # Order of dependencies in requires() does not affect fingerprint
    @dataclass(frozen=True)
    class OrderInsensitive(Task):
        work_dir: str
        reverse: bool = param(default=False, significant=False)

        def requires(self) -> list[Task]:
            deps: list[Task] = [
                LeafExtract(work_dir=self.work_dir, schema_version="1"),
                ReferenceData(work_dir=self.work_dir),
            ]
            return list(reversed(deps)) if self.reverse else deps

    assert (
        OrderInsensitive(work_dir="/tmp/w", reverse=False).fingerprint()
        == OrderInsensitive(work_dir="/tmp/w", reverse=True).fingerprint()
    )


def test_fingerprint_detects_cycles_and_rejects_async_requires() -> None:
    with pytest.raises(ValueError, match="Cycle detected"):
        CycleA().fingerprint()

    with pytest.raises(TypeError, match=r"requires\(\) is async"):
        AsyncRequiresTask().fingerprint()


# ---------------------------------------------------------------------------
# End-to-end cascading invalidation through DAGWorkflow
# ---------------------------------------------------------------------------


async def test_fingerprint_cascading_invalidation_end_to_end(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"fp-e2e-q-{uuid.uuid4().hex[:8]}"
    work_dir = str(tmp_path)

    report_v1 = FinalReport(work_dir=work_dir, extract_version="1")
    report_v2 = FinalReport(work_dir=work_dir, extract_version="2")
    ref_id = TaskSpec.from_task(ReferenceData(work_dir=work_dir)).task_id()

    async with create_worker(temporal_env.client, task_queue=queue):
        # Run 1: all 4 tasks execute
        s1 = await run_task(
            temporal_env.client, report_v1, options=RunOptions(task_queue=queue)
        )
        assert s1.succeeded()
        assert s1.counts()[TaskStatus.SUCCEEDED] == 4
        assert report_v1.output().read_text() == (
            "clean(extract:1,v=1)+reference-static"
        )

        # Run 2: same version -> root pruned immediately as ALREADY_DONE
        s2 = await run_task(
            temporal_env.client, report_v1, options=RunOptions(task_queue=queue)
        )
        assert s2.succeeded()
        assert s2.counts()[TaskStatus.ALREADY_DONE] == 1
        assert s2.counts()[TaskStatus.SUCCEEDED] == 0

        # Run 3: bump extract_version="2" -> LeafExtract, CleanTransform, FinalReport
        # all get new fingerprint paths and recompute; ReferenceData stays ALREADY_DONE
        # and v1 outputs remain intact alongside v2 outputs.
        s3 = await run_task(
            temporal_env.client, report_v2, options=RunOptions(task_queue=queue)
        )
        assert s3.succeeded()
        assert s3.outcomes[ref_id].status == TaskStatus.ALREADY_DONE
        assert s3.counts()[TaskStatus.SUCCEEDED] == 3
        assert s3.counts()[TaskStatus.ALREADY_DONE] == 1
        assert report_v2.output().read_text() == (
            "clean(extract:2,v=1)+reference-static"
        )
        assert report_v1.output().exists()


def test_fingerprint_preserves_dict_keys_and_nested_structure() -> None:
    @dataclass(frozen=True)
    class NamedPair(Task):
        work_dir: str
        swapped: bool = param(default=False, significant=False)
        reorder_keys: bool = param(default=False, significant=False)

        def requires(self) -> dict[str, Task]:
            a = LeafExtract(work_dir=self.work_dir, schema_version="1")
            b = ReferenceData(work_dir=self.work_dir)
            if self.swapped:
                return {"left": b, "right": a}
            if self.reorder_keys:
                return {"right": b, "left": a}
            return {"left": a, "right": b}

    base = NamedPair(work_dir="/tmp/w")
    reordered = NamedPair(work_dir="/tmp/w", reorder_keys=True)
    swapped = NamedPair(work_dir="/tmp/w", swapped=True)

    # Dict key insertion order does not change the fingerprint
    assert base.fingerprint() == reordered.fingerprint()
    # Swapping which task is bound to which dict key DOES change the fingerprint
    assert base.fingerprint() != swapped.fingerprint()

    @dataclass(frozen=True)
    class NestedDictWithList(Task):
        work_dir: str
        reverse_list: bool = param(default=False, significant=False)

        def requires(self) -> Any:
            items: list[Task] = [
                LeafExtract(work_dir=self.work_dir, schema_version="1"),
                ReferenceData(work_dir=self.work_dir),
            ]
            return {"group": list(reversed(items)) if self.reverse_list else items}

    # Nested list inside a dict remains order-insensitive
    assert (
        NestedDictWithList(work_dir="/tmp/w", reverse_list=False).fingerprint()
        == NestedDictWithList(work_dir="/tmp/w", reverse_list=True).fingerprint()
    )


_WRAPPER_RUNS: dict[str, int] = {}


@dataclass(frozen=True)
class VersionedBranch(Task):
    name: str
    work_dir: str
    run_key: str
    version: str = "1"

    def output(self) -> LocalTarget:
        return LocalTarget(
            f"{self.work_dir}/branch_{self.name}_{self.fingerprint()}.txt"
        )

    def run(self) -> None:
        key = f"{self.run_key}:{self.name}"
        _WRAPPER_RUNS[key] = _WRAPPER_RUNS.get(key, 0) + 1
        self.output().write_text(f"{self.name}:{self.version}")


@dataclass(frozen=True)
class VersionedWrapper(WrapperTask):
    work_dir: str
    run_key: str
    branch_a_version: str = "1"

    def requires(self) -> list[Task]:
        return [
            VersionedBranch(
                name="a",
                work_dir=self.work_dir,
                run_key=self.run_key,
                version=self.branch_a_version,
            ),
            VersionedBranch(
                name="b",
                work_dir=self.work_dir,
                run_key=self.run_key,
                version="1",
            ),
        ]


async def test_versioned_wrapper_task_prunes_unchanged_and_recomputes_bumped_branch(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"wrap-ver-q-{run_key}"

    wrapper_v1 = VersionedWrapper(work_dir=str(tmp_path), run_key=run_key)
    wrapper_v2 = VersionedWrapper(
        work_dir=str(tmp_path), run_key=run_key, branch_a_version="2"
    )
    wrapper_v1_id = TaskSpec.from_task(wrapper_v1).task_id()
    branch_a_v2_id = TaskSpec.from_task(
        VersionedBranch(name="a", work_dir=str(tmp_path), run_key=run_key, version="2")
    ).task_id()
    branch_b_id = TaskSpec.from_task(
        VersionedBranch(name="b", work_dir=str(tmp_path), run_key=run_key, version="1")
    ).task_id()

    async with create_worker(temporal_env.client, task_queue=queue):
        s1 = await run_task(
            temporal_env.client, wrapper_v1, options=RunOptions(task_queue=queue)
        )
        assert s1.succeeded()
        assert _WRAPPER_RUNS[f"{run_key}:a"] == 1
        assert _WRAPPER_RUNS[f"{run_key}:b"] == 1

        s2 = await run_task(
            temporal_env.client, wrapper_v1, options=RunOptions(task_queue=queue)
        )
        assert s2.succeeded()
        assert s2.outcomes[wrapper_v1_id].status == TaskStatus.ALREADY_DONE
        assert s2.counts()[TaskStatus.SUCCEEDED] == 0

        s3 = await run_task(
            temporal_env.client, wrapper_v2, options=RunOptions(task_queue=queue)
        )
        assert s3.succeeded()
        assert s3.outcomes[branch_a_v2_id].status == TaskStatus.SUCCEEDED
        assert s3.outcomes[branch_b_id].status == TaskStatus.ALREADY_DONE
        assert _WRAPPER_RUNS[f"{run_key}:a"] == 2
        assert _WRAPPER_RUNS[f"{run_key}:b"] == 1


def test_fingerprint_memoizes_on_frozen_dataclass_and_excludes_cache_from_spec() -> (
    None
):
    requires_calls = 0

    @dataclass(frozen=True)
    class MemoizedTask(Task):
        work_dir: str

        def requires(self) -> list[Task]:
            nonlocal requires_calls
            requires_calls += 1
            return [LeafExtract(work_dir=self.work_dir, schema_version="1")]

    task = MemoizedTask(work_dir="/tmp/memo")
    fp1 = task.fingerprint()
    fp2 = task.fingerprint()
    fp32 = task.fingerprint(length=32)

    assert fp1 == fp2
    assert len(fp32) == 32
    assert fp32.startswith(fp1)
    assert requires_calls == 1

    spec = TaskSpec.from_task(task)
    assert "_fingerprint_cache" not in spec.params
