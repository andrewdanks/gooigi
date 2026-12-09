"""Global logical resource manager implemented as a Temporal Entity Workflow.

This models Luigi's `resources = {"postgres": 2, "gpu": 1}` semaphore across
independent DAG runs using Temporal's Entity Workflow (Actor) pattern:

- `acquire` is a Workflow Update that blocks atomically until all requested
  resources are simultaneously available (avoiding multi-resource deadlocks) and
  is idempotent per `lease_id`.
- `release` is a Workflow Signal that frees a held lease.
- After `continue_as_new_threshold` operations (and once all handlers finish),
  the workflow calls `continue_as_new` with its current `ResourceState` so
  event history stays bounded forever.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from temporalio import workflow

DEFAULT_RESOURCE_MANAGER_ID = "luigi-resource-manager"


@dataclass
class ResourceState:
    """Durable state carried across Continue-As-New generations."""

    capacity: dict[str, int]
    leases: dict[str, dict[str, int]] = field(default_factory=dict)
    continue_as_new_threshold: int = 500
    waiters: dict[str, dict[str, int]] = field(default_factory=dict)


@workflow.defn
class ResourceManagerWorkflow:
    """Long-lived Entity Workflow managing global logical resource leases."""

    @workflow.init
    def __init__(self, state: ResourceState) -> None:
        self._state = ResourceState(
            capacity=dict(state.capacity),
            leases={k: dict(v) for k, v in state.leases.items()},
            continue_as_new_threshold=state.continue_as_new_threshold,
        )
        self._waiters: dict[str, dict[str, int]] = {}
        self._ops: int = 0

    def _update_current_details(self) -> None:
        lines = [
            "### Resource Pool",
            "",
            "| Resource | Used | Capacity | Waiting |",
            "|---|---:|---:|---:|",
        ]
        for name, cap in sorted(self._state.capacity.items()):
            waiting = sum(1 for req in self._waiters.values() if req.get(name, 0) > 0)
            lines.append(f"| `{name}` | {self._used(name)} | {cap} | {waiting} |")
        if self._state.leases:
            lines.extend(["", "### Active Leases", ""])
            for lease_id, req in sorted(self._state.leases.items()):
                lines.append(f"- `{lease_id}`: `{req}`")
        else:
            lines.extend(["", "_No active leases._"])
        if self._waiters:
            lines.extend(["", "### Queued Waiters", ""])
            for lease_id, req in sorted(self._waiters.items()):
                lines.append(f"- `{lease_id}`: `{req}`")
        workflow.set_current_details("\n".join(lines))

    @workflow.run
    async def run(self, state: ResourceState) -> None:
        """Run indefinitely, calling Continue-As-New once the operation threshold is reached."""
        self._update_current_details()
        await workflow.wait_condition(
            lambda: (
                (
                    self._ops >= self._state.continue_as_new_threshold
                    or workflow.info().is_continue_as_new_suggested()
                )
                and workflow.all_handlers_finished()
            )
        )
        workflow.logger.debug(
            "Rotating ResourceManagerWorkflow via Continue-As-New (%d ops, %d active leases)",
            self._ops,
            len(self._state.leases),
        )
        workflow.continue_as_new(self._state)

    def _used(self, name: str) -> int:
        return sum(lease.get(name, 0) for lease in self._state.leases.values())

    def _can_allocate(self, req: dict[str, int]) -> bool:
        return all(
            self._used(name) + amount <= self._state.capacity.get(name, 0)
            for name, amount in req.items()
        )

    @workflow.update
    async def acquire(self, lease_id: str, req: dict[str, int]) -> None:
        """Atomically acquire all requested resources for `lease_id`.

        Idempotent on `lease_id`: retrying with the same `lease_id` while
        already holding a lease succeeds immediately without double-charging.
        Uses a Mesa-style `while` loop around `wait_condition` so concurrent
        waiters always re-verify available capacity upon waking.
        """
        self._ops += 1
        if lease_id not in self._state.leases and not self._can_allocate(req):
            self._waiters[lease_id] = dict(req)
            self._update_current_details()
        try:
            while lease_id not in self._state.leases and not self._can_allocate(req):
                await workflow.wait_condition(
                    lambda: lease_id in self._state.leases or self._can_allocate(req)
                )
            if lease_id not in self._state.leases:
                self._state.leases[lease_id] = dict(req)
                workflow.logger.debug("Acquired lease %s: %s", lease_id, req)
        finally:
            self._waiters.pop(lease_id, None)
            self._update_current_details()

    @acquire.validator
    def validate_acquire(self, lease_id: str, req: dict[str, int]) -> None:
        """Reject negative resource requests or requests exceeding configured capacity."""
        for name, amount in req.items():
            if amount < 0:
                raise ValueError(
                    f"Resource request for {name!r} must be non-negative, got {amount}"
                )
            cap = self._state.capacity.get(name, 0)
            if amount > cap:
                raise ValueError(
                    f"Requested {amount} of resource {name!r}, exceeding capacity {cap}"
                )

    @workflow.signal
    def release(self, lease_id: str) -> None:
        """Release all resources associated with `lease_id`."""
        self._ops += 1
        removed = self._state.leases.pop(lease_id, None)
        if removed is not None:
            workflow.logger.debug("Released lease %s: %s", lease_id, removed)
        self._update_current_details()

    @workflow.signal
    def set_capacity(self, capacity: dict[str, int]) -> None:
        """Update logical resource capacity limits at runtime."""
        self._ops += 1
        for name, limit in capacity.items():
            if limit >= 0:
                self._state.capacity[name] = limit
        self._update_current_details()

    @workflow.query
    def get_state(self) -> ResourceState:
        """Return a snapshot of current resource capacity, active leases, and waiters."""
        return ResourceState(
            capacity=dict(self._state.capacity),
            leases={k: dict(v) for k, v in self._state.leases.items()},
            continue_as_new_threshold=self._state.continue_as_new_threshold,
            waiters={k: dict(v) for k, v in self._waiters.items()},
        )
