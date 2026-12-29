"""Dry-run DAG planner (`gooigi plan`) that inspects static dependencies without executing tasks."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from enum import StrEnum
import inspect
from typing import Any

from gooigi.spec import TaskSpec
from gooigi.task import (
    ExternalTask,
    Task,
    _iter_tasks,
    _maybe_await,
    _targets_complete,
    _targets_complete_async,
    _targets_have_async_check,
)


class PlanAction(StrEnum):
    """Planned action for a single task during a dry-run `gooigi plan`."""

    RUN = "RUN"
    ALREADY_DONE = "ALREADY_DONE"
    MISSING_EXTERNAL = "MISSING_EXTERNAL"


@dataclass(frozen=True)
class PlannedTask:
    """Dry-run plan entry for a single task in a static DAG.

    Attributes:
        task_id: Canonical `TaskSpec.task_id()`.
        label: Human-readable task display name.
        class_name: Task class name.
        module: Module path defining the task class.
        action: Planned `PlanAction` (`RUN`, `ALREADY_DONE`, or `MISSING_EXTERNAL`).
        task_queue: Custom Temporal task queue declared on `TaskConfig`, if any.
        resources: Logical resource units declared on `TaskConfig.resources`.
        dependencies: Upstream `task_id`s returned by static `requires()`.
        may_yield_dynamic: `True` if `task.run` is a sync or async generator that
            may discover additional dependencies at runtime.
    """

    task_id: str
    label: str
    class_name: str
    module: str
    action: PlanAction
    task_queue: str | None = None
    resources: dict[str, int] = field(default_factory=dict)
    dependencies: tuple[str, ...] = ()
    may_yield_dynamic: bool = False


@dataclass(frozen=True)
class DAGPlan:
    """Complete dry-run execution plan for a `Task` DAG.

    Attributes:
        root_task_id: Canonical `task_id` of the root task.
        tasks: Mapping of `task_id` to `PlannedTask` in topological execution
            order (upstream dependencies before downstream dependents).
        edges: Directed dependency edges `(dependent_task_id, upstream_task_id)`.
    """

    root_task_id: str
    tasks: dict[str, PlannedTask] = field(default_factory=dict)
    edges: list[tuple[str, str]] = field(default_factory=list)

    def counts(self) -> dict[PlanAction, int]:
        """Return counts of planned tasks per `PlanAction`."""
        result = {action: 0 for action in PlanAction}
        for item in self.tasks.values():
            result[item.action] += 1
        return result

    def has_missing_externals(self) -> bool:
        """Return `True` if any required `ExternalTask` target is currently missing."""
        return any(
            item.action == PlanAction.MISSING_EXTERNAL for item in self.tasks.values()
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize this plan into a JSON-safe dictionary."""
        counts = {action.value: count for action, count in self.counts().items()}
        return {
            "root_task_id": self.root_task_id,
            "total_tasks": len(self.tasks),
            "counts": counts,
            "has_missing_externals": self.has_missing_externals(),
            "tasks": [
                {
                    "task_id": item.task_id,
                    "label": item.label,
                    "class_name": item.class_name,
                    "module": item.module,
                    "action": item.action.value,
                    "task_queue": item.task_queue,
                    "resources": dict(item.resources),
                    "dependencies": list(item.dependencies),
                    "may_yield_dynamic": item.may_yield_dynamic,
                }
                for item in self.tasks.values()
            ],
            "edges": [{"source": s, "target": t} for s, t in self.edges],
        }

    def format(self, *, color: bool = False, width: int = 72) -> str:
        """Render a human-readable execution plan summary and topological task list."""
        reset = "\x1b[0m" if color else ""
        bold = "\x1b[1m" if color else ""
        dim = "\x1b[2m" if color else ""
        green = "\x1b[32m" if color else ""
        red = "\x1b[31m" if color else ""
        cyan = "\x1b[36m" if color else ""
        magenta = "\x1b[35m" if color else ""

        eff_width = max(40, width)
        counts = self.counts()
        total = len(self.tasks)
        root_item = self.tasks.get(self.root_task_id)
        root_label = root_item.label if root_item else self.root_task_id

        summary_parts: list[str] = [f"{total} total"]
        if counts[PlanAction.RUN]:
            summary_parts.append(f"{cyan}{counts[PlanAction.RUN]} to run{reset}")
        if counts[PlanAction.ALREADY_DONE]:
            summary_parts.append(
                f"{dim}{counts[PlanAction.ALREADY_DONE]} already done{reset}"
            )
        if counts[PlanAction.MISSING_EXTERNAL]:
            summary_parts.append(
                f"{red}{counts[PlanAction.MISSING_EXTERNAL]} missing external{reset}"
            )

        lines: list[str] = [
            f"{bold}{green if not self.has_missing_externals() else red}Gooigi Plan{reset}",
            f"{dim}{'─' * eff_width}{reset}",
            f"{dim}Root    {reset}{root_label}",
            f"{dim}Tasks   {reset}{' · '.join(summary_parts)}",
            "",
        ]

        has_dynamic = False
        for item in self.tasks.values():
            if item.action == PlanAction.RUN:
                glyph = f"{cyan}▶{reset}"
                tag = f"{cyan}RUN{reset}"
                label_txt = item.label
            elif item.action == PlanAction.MISSING_EXTERNAL:
                glyph = f"{red}✗{reset}"
                tag = f"{red}MISSING EXTERNAL{reset}"
                label_txt = f"{red}{item.label}{reset}"
            else:
                glyph = f"{dim}⊘{reset}"
                tag = f"{dim}ALREADY_DONE{reset}"
                label_txt = f"{dim}{item.label}{reset}"

            extras: list[str] = []
            if item.task_queue:
                extras.append(f"queue={item.task_queue}")
            if item.resources:
                res_str = ",".join(
                    f"{k}={v}" for k, v in sorted(item.resources.items())
                )
                extras.append(f"resources={res_str}")
            if item.may_yield_dynamic:
                has_dynamic = True
                extras.append(f"{magenta}dynamic yield{reset}")

            extra_suffix = f"  {dim}[{'; '.join(extras)}]{reset}" if extras else ""
            lines.append(f"  {glyph} {label_txt}  ({tag}){extra_suffix}")

        if has_dynamic:
            lines.extend(
                [
                    "",
                    f"{dim}Note: Tasks marked 'dynamic yield' may discover additional dependencies at runtime.{reset}",
                ]
            )
        if self.has_missing_externals():
            lines.extend(
                [
                    "",
                    f"{red}Warning: One or more ExternalTask targets are missing and would fail if executed now.{reset}",
                ]
            )
        return "\n".join(lines)

    def __str__(self) -> str:
        return self.format()


async def _check_complete(task: Task) -> bool:
    if type(task).complete is not Task.complete:
        if inspect.iscoroutinefunction(task.complete):
            return bool(await task.complete())
        res = await asyncio.to_thread(task.complete)
        return bool(await _maybe_await(res))
    output = await asyncio.to_thread(task.output)
    if _targets_have_async_check(output):
        return await _targets_complete_async(output)
    return await asyncio.to_thread(_targets_complete, output)


async def aplan_task(
    task: Task,
    *,
    force: bool = False,
    force_upstream: bool = False,
) -> DAGPlan:
    """Compute a dry-run `DAGPlan` for `task` without executing any `run()` method.

    Mirrors `DAGWorkflow` backward pruning (`complete()`), diamond deduplication,
    cycle validation, `ExternalTask` protection, and `force`/`force_upstream`
    semantics without requiring a Temporal server or worker.
    """
    root_spec = TaskSpec.from_task(task)
    root_id = root_spec.task_id()

    planned: dict[str, PlannedTask] = {}
    edges: list[tuple[str, str]] = []
    edge_set: set[tuple[str, str]] = set()
    visiting: set[str] = set()

    def _should_force(t: Task, tid: str) -> bool:
        if isinstance(t, ExternalTask):
            return False
        if force_upstream:
            return True
        if force:
            return tid == root_id
        return False

    async def _visit(cur: Task) -> str:
        spec = TaskSpec.from_task(cur)
        tid = spec.task_id()
        if tid in planned:
            return tid
        if tid in visiting:
            raise ValueError(f"Cycle detected while planning {tid}")
        visiting.add(tid)
        try:
            should_force = _should_force(cur, tid)
            is_done = False if should_force else await _check_complete(cur)
            dep_ids: list[str] = []

            if is_done:
                action = PlanAction.ALREADY_DONE
            else:
                if inspect.iscoroutinefunction(cur.requires):
                    raw_deps: Any = await cur.requires()
                else:
                    raw_deps = await asyncio.to_thread(cur.requires)
                    if inspect.isawaitable(raw_deps):
                        raw_deps = await raw_deps
                deps = list(_iter_tasks(raw_deps))
                for dep in deps:
                    dep_tid = await _visit(dep)
                    dep_ids.append(dep_tid)
                    pair = (tid, dep_tid)
                    if pair not in edge_set:
                        edge_set.add(pair)
                        edges.append(pair)
                action = (
                    PlanAction.MISSING_EXTERNAL
                    if isinstance(cur, ExternalTask)
                    else PlanAction.RUN
                )

            may_yield = inspect.isgeneratorfunction(
                cur.run
            ) or inspect.isasyncgenfunction(cur.run)
            planned[tid] = PlannedTask(
                task_id=tid,
                label=spec.display_name(),
                class_name=spec.class_name,
                module=spec.module,
                action=action,
                task_queue=spec.config.task_queue,
                resources=dict(spec.config.resources),
                dependencies=tuple(dep_ids),
                may_yield_dynamic=may_yield,
            )
            return tid
        finally:
            visiting.discard(tid)

    await _visit(task)
    return DAGPlan(root_task_id=root_id, tasks=planned, edges=edges)


def plan_task(
    task: Task,
    *,
    force: bool = False,
    force_upstream: bool = False,
) -> DAGPlan:
    """Synchronous wrapper around `aplan_task()` for scripts and tests."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        raise RuntimeError(
            "plan_task() cannot be called from a running event loop; "
            "use `await aplan_task(...)` instead."
        )
    return asyncio.run(aplan_task(task, force=force, force_upstream=force_upstream))


__all__ = [
    "DAGPlan",
    "PlanAction",
    "PlannedTask",
    "aplan_task",
    "plan_task",
]
