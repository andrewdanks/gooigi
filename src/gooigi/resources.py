"""Global logical resource manager implemented as a Temporal Entity Workflow.

This models Luigi's ``resources = {"postgres": 2, "gpu": 1}`` semaphore across
independent DAG runs using Temporal's Entity Workflow (Actor) pattern:

- ``acquire`` is a Workflow Update that blocks atomically until all requested
  resources are simultaneously available (avoiding multi-resource deadlocks),
  enforces per-resource FIFO ordering so large requests are never starved, and
  is idempotent per ``lease_id``.
- ``release`` is a Workflow Signal that frees a held lease.
- ``renew`` is a Workflow Signal that extends a held lease's TTL when
  ``lease_ttl_seconds`` is enabled (self-healing leases leaked by hard workflow
  termination).
- When ``continue_as_new_threshold`` is reached (or Temporal suggests CAN),
  queued ``acquire`` updates yield ``False`` so ``all_handlers_finished()``
  drains promptly and ``continue_as_new`` rotates history without deadlocking.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass, field
from datetime import timedelta

from temporalio import workflow
from temporalio.exceptions import ApplicationError

DEFAULT_RESOURCE_MANAGER_ID = "resource-manager"
_MAX_CANCELLED_LEASES = 2000


@dataclass
class ResourceState:
    """Durable state carried across Continue-As-New generations."""

    capacity: dict[str, int]
    leases: dict[str, dict[str, int]] = field(default_factory=dict)
    continue_as_new_threshold: int = 500
    waiters: dict[str, dict[str, int]] = field(default_factory=dict)
    lease_ttl_seconds: float | None = 3600.0
    lease_expires_at: dict[str, float] = field(default_factory=dict)
    cancelled_leases: list[str] = field(default_factory=list)


@workflow.defn
class ResourceManagerWorkflow:
    """Long-lived Entity Workflow managing global logical resource leases."""

    @workflow.init
    def __init__(self, state: ResourceState) -> None:
        self._state = ResourceState(
            capacity=dict(state.capacity),
            leases={k: dict(v) for k, v in state.leases.items()},
            continue_as_new_threshold=state.continue_as_new_threshold,
            lease_ttl_seconds=state.lease_ttl_seconds,
            lease_expires_at=dict(state.lease_expires_at),
        )
        self._waiters: dict[str, dict[str, int]] = {}
        self._waiter_queue: list[str] = []
        self._cancelled_leases: dict[str, None] = dict.fromkeys(
            state.cancelled_leases[-_MAX_CANCELLED_LEASES:]
        )
        self._ops: int = 0

    def _mark_lease_cancelled(self, lease_id: str) -> None:
        self._cancelled_leases[lease_id] = None
        while len(self._cancelled_leases) > _MAX_CANCELLED_LEASES:
            oldest = next(iter(self._cancelled_leases))
            self._cancelled_leases.pop(oldest, None)

    def _should_continue_as_new(self) -> bool:
        return (
            self._ops >= self._state.continue_as_new_threshold
            or workflow.info().is_continue_as_new_suggested()
        )

    def _reap_expired_leases(self) -> bool:
        """Evict any leases whose TTL has elapsed."""
        if not self._state.lease_expires_at:
            return False
        now = workflow.time()
        expired = [
            lid for lid, exp in self._state.lease_expires_at.items() if exp <= now
        ]
        if not expired:
            return False
        for lid in expired:
            self._state.lease_expires_at.pop(lid, None)
            removed = self._state.leases.pop(lid, None)
            if removed is not None:
                workflow.logger.warning(
                    "Expired stale resource lease %s: %s", lid, removed
                )
        self._update_current_details()
        return True

    def _next_expiry_timeout(self) -> timedelta | None:
        if not self._state.lease_expires_at:
            return None
        earliest = min(self._state.lease_expires_at.values())
        delay = max(0.05, earliest - workflow.time())
        return timedelta(seconds=delay)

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
            for lease_id in self._waiter_queue:
                waiter_req = self._waiters.get(lease_id)
                if waiter_req is not None:
                    lines.append(f"- `{lease_id}`: `{waiter_req}`")
        workflow.set_current_details("\n".join(lines))

    @workflow.run
    async def run(self, state: ResourceState) -> None:
        """Run indefinitely, calling Continue-As-New once the operation threshold is reached."""
        self._update_current_details()
        while True:
            self._reap_expired_leases()
            if self._should_continue_as_new() and workflow.all_handlers_finished():
                break
            timeout = self._next_expiry_timeout()
            with contextlib.suppress(TimeoutError):
                await workflow.wait_condition(
                    lambda: (
                        self._should_continue_as_new()
                        and workflow.all_handlers_finished()
                    ),
                    timeout=timeout,
                )

        workflow.logger.debug(
            "Rotating ResourceManagerWorkflow via Continue-As-New (%d ops, %d active leases)",
            self._ops,
            len(self._state.leases),
        )
        self._state.cancelled_leases = list(self._cancelled_leases)
        workflow.continue_as_new(self._state)

    def _used(self, name: str) -> int:
        return sum(lease.get(name, 0) for lease in self._state.leases.values())

    def _can_allocate(self, req: dict[str, int]) -> bool:
        return all(
            self._used(name) + amount <= self._state.capacity.get(name, 0)
            for name, amount in req.items()
        )

    def _blocked_by_earlier_waiter(self, lease_id: str, req: dict[str, int]) -> bool:
        """Enforce FIFO fairness across overlapping resource requests."""
        needed = {name for name, amt in req.items() if amt > 0}
        if not needed:
            return False
        for other_id in self._waiter_queue:
            if other_id == lease_id:
                return False
            other_req = self._waiters.get(other_id)
            if other_req is None:
                continue
            if any(other_req.get(name, 0) > 0 for name in needed):
                return True
        return False

    def _exceeds_capacity(self, req: dict[str, int]) -> tuple[str, int, int] | None:
        """Return ``(name, amount, cap)`` if ``req`` can no longer fit in current capacity."""
        for name, amount in req.items():
            cap = self._state.capacity.get(name, 0)
            if amount > cap:
                return (name, amount, cap)
        return None

    def _can_allocate_for(self, lease_id: str, req: dict[str, int]) -> bool:
        return not self._blocked_by_earlier_waiter(
            lease_id, req
        ) and self._can_allocate(req)

    @workflow.update
    async def acquire(self, lease_id: str, req: dict[str, int]) -> bool:
        """Atomically acquire all requested resources for ``lease_id``.

        Returns ``True`` when the lease is held, or ``False`` if the resource
        manager is rotating via Continue-As-New and the caller should retry.

        * Idempotent on ``lease_id``: retrying while holding a lease succeeds
          immediately without double-charging.
        * FIFO-fair: overlapping resource requests are granted in arrival order
          so large multi-unit requests cannot be starved.
        * Fails immediately if ``set_capacity`` lowers capacity below the
          request (including capacity ``0``) while waiting.
        """
        self._ops += 1
        self._reap_expired_leases()

        if lease_id in self._cancelled_leases:
            self._cancelled_leases.pop(lease_id, None)
            self._waiters.pop(lease_id, None)
            if lease_id in self._waiter_queue:
                self._waiter_queue.remove(lease_id)
            self._update_current_details()
            raise ApplicationError(
                f"Resource lease {lease_id!r} was released before acquisition completed.",
                type="LeaseCancelled",
                non_retryable=True,
            )

        if lease_id in self._state.leases:
            if self._state.lease_ttl_seconds is not None:
                self._state.lease_expires_at[lease_id] = (
                    workflow.time() + self._state.lease_ttl_seconds
                )
            return True

        if not self._can_allocate_for(lease_id, req):
            if self._should_continue_as_new():
                return False
            if lease_id not in self._waiters:
                self._waiter_queue.append(lease_id)
            self._waiters[lease_id] = dict(req)
            self._update_current_details()

        try:
            while lease_id not in self._state.leases:
                if lease_id in self._cancelled_leases:
                    self._cancelled_leases.pop(lease_id, None)
                    raise ApplicationError(
                        f"Resource lease {lease_id!r} was released before acquisition completed.",
                        type="LeaseCancelled",
                        non_retryable=True,
                    )
                self._reap_expired_leases()
                exceeded = self._exceeds_capacity(req)
                if exceeded is not None:
                    name, amount, cap = exceeded
                    raise ApplicationError(
                        f"Requested {amount} of resource {name!r}, exceeding updated capacity {cap}",
                        type="CapacityReducedError",
                        non_retryable=True,
                    )
                if self._can_allocate_for(lease_id, req):
                    break
                if self._should_continue_as_new():
                    return False
                timeout = self._next_expiry_timeout()
                with contextlib.suppress(TimeoutError):
                    await workflow.wait_condition(
                        lambda: (
                            lease_id in self._state.leases
                            or lease_id in self._cancelled_leases
                            or self._exceeds_capacity(req) is not None
                            or self._can_allocate_for(lease_id, req)
                            or self._should_continue_as_new()
                        ),
                        timeout=timeout,
                    )

            if lease_id in self._cancelled_leases:
                self._cancelled_leases.pop(lease_id, None)
                raise ApplicationError(
                    f"Resource lease {lease_id!r} was released before acquisition completed.",
                    type="LeaseCancelled",
                    non_retryable=True,
                )

            if lease_id not in self._state.leases:
                self._state.leases[lease_id] = dict(req)
                if self._state.lease_ttl_seconds is not None:
                    self._state.lease_expires_at[lease_id] = (
                        workflow.time() + self._state.lease_ttl_seconds
                    )
                workflow.logger.debug("Acquired lease %s: %s", lease_id, req)
            return True
        finally:
            self._waiters.pop(lease_id, None)
            if lease_id in self._waiter_queue:
                self._waiter_queue.remove(lease_id)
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
        """Release all resources associated with ``lease_id`` (or cancel a waiting acquire)."""
        self._ops += 1
        self._state.lease_expires_at.pop(lease_id, None)
        removed = self._state.leases.pop(lease_id, None)
        waiter_removed = self._waiters.pop(lease_id, None)
        if lease_id in self._waiter_queue:
            self._waiter_queue.remove(lease_id)
        if removed is not None:
            workflow.logger.debug("Released lease %s: %s", lease_id, removed)
        elif waiter_removed is not None:
            workflow.logger.debug(
                "Cancelled waiting lease %s: %s", lease_id, waiter_removed
            )
            self._mark_lease_cancelled(lease_id)
        else:
            # Guard against a release signal arriving before an in-flight acquire
            # update (for example, when a DAG is cancelled while waiting to enqueue).
            self._mark_lease_cancelled(lease_id)
        self._update_current_details()

    @workflow.signal
    def renew(self, lease_id: str, ttl_seconds: float | None = None) -> None:
        """Extend the TTL for an active ``lease_id``."""
        if lease_id not in self._state.leases:
            return
        ttl = ttl_seconds if ttl_seconds is not None else self._state.lease_ttl_seconds
        if ttl is not None and ttl > 0:
            self._ops += 1
            self._state.lease_expires_at[lease_id] = workflow.time() + ttl

    @workflow.update
    def renew_lease(self, lease_id: str, ttl_seconds: float | None = None) -> bool:
        """Extend the TTL for an active ``lease_id`` and return whether it is still held."""
        self._reap_expired_leases()
        if lease_id not in self._state.leases:
            return False
        ttl = ttl_seconds if ttl_seconds is not None else self._state.lease_ttl_seconds
        if ttl is not None and ttl > 0:
            self._ops += 1
            self._state.lease_expires_at[lease_id] = workflow.time() + ttl
        return True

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
            lease_ttl_seconds=self._state.lease_ttl_seconds,
            lease_expires_at=dict(self._state.lease_expires_at),
        )
