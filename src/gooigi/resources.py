"""Global logical resource manager implemented as a Temporal Entity Workflow.

This models Luigi's `resources = {"postgres": 2, "gpu": 1}` semaphore across
independent DAG runs using Temporal's Entity Workflow (Actor) pattern:

- `try_acquire` is a synchronous, non-blocking Workflow Update that grants a
  lease immediately when capacity is available or enqueues the caller in strict
  per-resource FIFO order without holding a Temporal in-flight Update slot open
  (avoiding Temporal's `maxInFlightUpdates` limit and cross-pool starvation).
- `check_lease` is a read-only Query (zero history events) that queued callers
  poll until promoted into a lease.
- `release` is a Workflow Signal that frees a held lease (or cancels a queued
  waiter) and immediately promotes eligible FIFO waiters into leases.
- `renew_lease` extends a held lease's TTL when `lease_ttl_seconds` is enabled
  (self-healing leases leaked by hard workflow termination).
- `continue_as_new_threshold` rotates workflow history cleanly via
  Continue-As-New while preserving active leases, FIFO waiter order, and
  failure tombstones.
"""

from __future__ import annotations

import contextlib
from dataclasses import dataclass, field
from datetime import timedelta
from typing import Any

from temporalio import workflow
from temporalio.exceptions import ApplicationError

from gooigi._formatting import format_resource_pool_current_details

DEFAULT_RESOURCE_MANAGER_ID = "resource-manager"
_MAX_CANCELLED_LEASES = 2000
_MAX_FAILED_WAITERS = 2000
_MIN_WAITER_TTL_SECONDS = 60.0
_MAX_CURRENT_DETAILS_LEASES = 100
_MAX_CURRENT_DETAILS_WAITERS = 100


@dataclass
class ResourceState:
    """Durable state carried across Continue-As-New generations.

    Attributes:
        capacity: Mapping of resource pool names to maximum concurrent units.
        leases: Currently held leases mapping `lease_id` to `{resource: units}`.
        continue_as_new_threshold: Number of acquire/release/renew operations
            before rotating workflow history via Continue-As-New.
        waiters: Queued waiters mapping `lease_id` to `{resource: units}`.
        lease_ttl_seconds: Optional lease expiration TTL in seconds, or `None`
            to disable automatic lease expiration.
        lease_expires_at: Internal workflow-time deadlines keyed by `lease_id`.
        cancelled_leases: Recently cancelled lease IDs carried across rotation.
        waiter_order: FIFO waiter order preserved across Continue-As-New.
        waiter_expires_at: Optional workflow-time expiry deadlines for queued
            waiters.
        failed_waiters: Tombstones for queued waiters rejected by runtime
            capacity reductions (`lease_id -> [error_type, message]`).
    """

    capacity: dict[str, int]
    leases: dict[str, dict[str, int]] = field(default_factory=dict)
    continue_as_new_threshold: int = 500
    waiters: dict[str, dict[str, int]] = field(default_factory=dict)
    lease_ttl_seconds: float | None = 3600.0
    lease_expires_at: dict[str, float] = field(default_factory=dict)
    cancelled_leases: list[str] = field(default_factory=list)
    waiter_order: list[str] = field(default_factory=list)
    waiter_expires_at: dict[str, float] = field(default_factory=dict)
    failed_waiters: dict[str, list[str]] = field(default_factory=dict)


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
        self._waiter_expires_at: dict[str, float] = {}
        for lid in state.waiter_order:
            req = state.waiters.get(lid)
            if req is None:
                continue
            self._waiters[lid] = dict(req)
            self._waiter_queue.append(lid)
            exp = state.waiter_expires_at.get(lid)
            if exp is not None:
                self._waiter_expires_at[lid] = exp
        self._cancelled_leases: dict[str, None] = dict.fromkeys(
            state.cancelled_leases[-_MAX_CANCELLED_LEASES:]
        )
        self._failed_waiters: dict[str, tuple[str, str]] = {}
        for lid, pair in list(state.failed_waiters.items())[-_MAX_FAILED_WAITERS:]:
            if isinstance(pair, list) and len(pair) == 2:
                self._failed_waiters[lid] = (str(pair[0]), str(pair[1]))
        self._ops: int = 0

    def _mark_lease_cancelled(self, lease_id: str) -> None:
        self._cancelled_leases[lease_id] = None
        while len(self._cancelled_leases) > _MAX_CANCELLED_LEASES:
            oldest = next(iter(self._cancelled_leases))
            self._cancelled_leases.pop(oldest, None)

    def _mark_waiter_failed(self, lease_id: str, err_type: str, message: str) -> None:
        self._failed_waiters[lease_id] = (err_type, message)
        while len(self._failed_waiters) > _MAX_FAILED_WAITERS:
            oldest = next(iter(self._failed_waiters))
            self._failed_waiters.pop(oldest, None)

    def _should_continue_as_new(self) -> bool:
        return (
            self._ops >= self._state.continue_as_new_threshold
            or workflow.info().is_continue_as_new_suggested()
        )

    def _used(self, name: str) -> int:
        return sum(lease.get(name, 0) for lease in self._state.leases.values())

    def _can_allocate(self, req: dict[str, int]) -> bool:
        return all(
            self._used(name) + amount <= self._state.capacity.get(name, 0)
            for name, amount in req.items()
        )

    def _exceeds_capacity(self, req: dict[str, int]) -> tuple[str, int, int] | None:
        for name, amount in req.items():
            cap = self._state.capacity.get(name, 0)
            if amount > cap:
                return (name, amount, cap)
        return None

    def _blocked_by_earlier_waiter(self, lease_id: str, req: dict[str, int]) -> bool:
        """Enforce FIFO fairness across overlapping resource requests."""
        needed = {name for name, amt in req.items() if amt > 0}
        if not needed:
            return False
        for other_id in self._waiter_queue:
            if other_id == lease_id:
                return False
            other_req = self._waiters.get(other_id)
            if other_req is not None and any(
                other_req.get(name, 0) > 0 for name in needed
            ):
                return True
        return False

    def _can_allocate_for(self, lease_id: str, req: dict[str, int]) -> bool:
        return not self._blocked_by_earlier_waiter(
            lease_id, req
        ) and self._can_allocate(req)

    def _grant_lease(self, lease_id: str, req: dict[str, int]) -> None:
        self._state.leases[lease_id] = dict(req)
        if self._state.lease_ttl_seconds is not None:
            self._state.lease_expires_at[lease_id] = (
                workflow.time() + self._state.lease_ttl_seconds
            )
        self._waiters.pop(lease_id, None)
        self._waiter_expires_at.pop(lease_id, None)
        if lease_id in self._waiter_queue:
            self._waiter_queue.remove(lease_id)
        workflow.logger.debug("Acquired lease %s: %s", lease_id, req)

    def _fail_impossible_waiters(self) -> bool:
        """Evict queued waiters whose requests exceed current capacity."""
        changed = False
        for lid in list(self._waiter_queue):
            req = self._waiters.get(lid)
            if req is None:
                continue
            exceeded = self._exceeds_capacity(req)
            if exceeded is not None:
                name, amount, cap = exceeded
                msg = (
                    f"Requested {amount} of resource {name!r}, "
                    f"exceeding updated capacity {cap}"
                )
                self._waiters.pop(lid, None)
                self._waiter_expires_at.pop(lid, None)
                self._waiter_queue.remove(lid)
                self._mark_waiter_failed(lid, "CapacityReducedError", msg)
                changed = True
        return changed

    def _promote_waiters(self) -> bool:
        """Promote eligible queued waiters into active leases in strict FIFO order."""
        changed = self._fail_impossible_waiters()
        if not self._waiter_queue:
            return changed

        while True:
            promoted_any = False
            for lid in list(self._waiter_queue):
                req = self._waiters.get(lid)
                if req is None:
                    self._waiter_queue.remove(lid)
                    continue
                if lid in self._cancelled_leases:
                    self._waiters.pop(lid, None)
                    self._waiter_expires_at.pop(lid, None)
                    self._waiter_queue.remove(lid)
                    changed = True
                    promoted_any = True
                    continue
                if self._can_allocate_for(lid, req):
                    self._grant_lease(lid, req)
                    changed = True
                    promoted_any = True
            if not promoted_any:
                break
        return changed

    def _reap_expired_leases(self) -> bool:
        """Evict leases and abandoned waiters whose TTL has elapsed."""
        now = workflow.time()
        changed = False

        for lid in [
            lid for lid, exp in self._state.lease_expires_at.items() if exp <= now
        ]:
            self._state.lease_expires_at.pop(lid, None)
            removed = self._state.leases.pop(lid, None)
            if removed is not None:
                changed = True
                workflow.logger.warning(
                    "Expired stale resource lease %s: %s", lid, removed
                )

        for lid in [lid for lid, exp in self._waiter_expires_at.items() if exp <= now]:
            self._waiter_expires_at.pop(lid, None)
            removed_w = self._waiters.pop(lid, None)
            if lid in self._waiter_queue:
                self._waiter_queue.remove(lid)
            if removed_w is not None:
                changed = True
                workflow.logger.warning(
                    "Expired stale resource waiter %s: %s", lid, removed_w
                )

        if changed:
            self._promote_waiters()
            self._update_current_details()
        return changed

    def _earliest_expiry(self) -> float | None:
        deadlines = list(self._state.lease_expires_at.values())
        deadlines.extend(self._waiter_expires_at.values())
        return min(deadlines) if deadlines else None

    def _update_current_details(self) -> None:
        workflow.set_current_details(
            format_resource_pool_current_details(
                self._state.capacity,
                self._state.leases,
                self._waiters,
                self._waiter_queue,
                max_leases=_MAX_CURRENT_DETAILS_LEASES,
                max_waiters=_MAX_CURRENT_DETAILS_WAITERS,
            )
        )

    @workflow.run
    async def run(self, state: ResourceState) -> None:
        """Run indefinitely, calling Continue-As-New once the operation threshold is reached."""
        self._promote_waiters()
        self._update_current_details()
        while True:
            self._reap_expired_leases()
            if self._should_continue_as_new() and workflow.all_handlers_finished():
                break
            armed_expiry = self._earliest_expiry()
            timeout = (
                timedelta(seconds=max(0.05, armed_expiry - workflow.time()))
                if armed_expiry is not None
                else None
            )

            def _should_wake(armed: float | None = armed_expiry) -> bool:
                if self._should_continue_as_new() and workflow.all_handlers_finished():
                    return True
                cur = self._earliest_expiry()
                return cur is not None and (armed is None or cur < armed)

            with contextlib.suppress(TimeoutError):
                await workflow.wait_condition(_should_wake, timeout=timeout)

        workflow.logger.debug(
            "Rotating ResourceManagerWorkflow via Continue-As-New (%d ops, %d active leases, %d waiters)",
            self._ops,
            len(self._state.leases),
            len(self._waiters),
        )
        self._state.cancelled_leases = list(self._cancelled_leases)
        self._state.waiter_order = list(self._waiter_queue)
        self._state.waiters = {
            lid: dict(self._waiters[lid])
            for lid in self._waiter_queue
            if lid in self._waiters
        }
        self._state.waiter_expires_at = {
            lid: exp
            for lid, exp in self._waiter_expires_at.items()
            if lid in self._state.waiters
        }
        self._state.failed_waiters = {
            lid: [err_type, msg]
            for lid, (err_type, msg) in self._failed_waiters.items()
        }
        workflow.continue_as_new(self._state)

    @workflow.update
    def try_acquire(self, lease_id: str, req: dict[str, int]) -> dict[str, Any]:
        """Non-blocking acquire: grant immediately or enqueue in strict FIFO order.

        Returns immediately with ``status`` equal to ``"acquired"`` or
        ``"queued"`` without holding a Temporal in-flight Update slot open.
        Queued callers poll the read-only :meth:`check_lease` Query until
        promoted into a lease.
        """
        self._ops += 1
        self._reap_expired_leases()

        if lease_id in self._cancelled_leases:
            self._cancelled_leases.pop(lease_id, None)
            self._waiters.pop(lease_id, None)
            self._waiter_expires_at.pop(lease_id, None)
            if lease_id in self._waiter_queue:
                self._waiter_queue.remove(lease_id)
            self._promote_waiters()
            self._update_current_details()
            raise ApplicationError(
                f"Resource lease {lease_id!r} was released before acquisition completed.",
                type="LeaseCancelled",
                non_retryable=True,
            )

        if lease_id in self._failed_waiters:
            err_type, err_msg = self._failed_waiters.pop(lease_id)
            raise ApplicationError(err_msg, type=err_type, non_retryable=True)

        if lease_id in self._state.leases:
            if self._state.lease_ttl_seconds is not None:
                self._state.lease_expires_at[lease_id] = (
                    workflow.time() + self._state.lease_ttl_seconds
                )
            return {
                "status": "acquired",
                "acquired": True,
                "lease_ttl_seconds": self._state.lease_ttl_seconds,
            }

        exceeded = self._exceeds_capacity(req)
        if exceeded is not None:
            name, amount, cap = exceeded
            raise ApplicationError(
                f"Requested {amount} of resource {name!r}, exceeding updated capacity {cap}",
                type="CapacityReducedError",
                non_retryable=True,
            )

        if self._can_allocate_for(lease_id, req):
            self._grant_lease(lease_id, req)
            self._update_current_details()
            return {
                "status": "acquired",
                "acquired": True,
                "lease_ttl_seconds": self._state.lease_ttl_seconds,
            }

        if lease_id not in self._waiters:
            self._waiter_queue.append(lease_id)
        self._waiters[lease_id] = dict(req)
        if self._state.lease_ttl_seconds is not None:
            waiter_ttl = max(_MIN_WAITER_TTL_SECONDS, self._state.lease_ttl_seconds)
            self._waiter_expires_at[lease_id] = workflow.time() + waiter_ttl
        self._update_current_details()
        return {
            "status": "queued",
            "acquired": False,
            "lease_ttl_seconds": self._state.lease_ttl_seconds,
            "position": self._waiter_queue.index(lease_id),
        }

    @try_acquire.validator
    def validate_try_acquire(self, lease_id: str, req: dict[str, int]) -> None:
        """Reject negative resource requests or requests exceeding configured capacity."""
        if lease_id in self._state.leases:
            return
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

    @workflow.query
    def check_lease(self, lease_id: str) -> dict[str, Any]:
        """Read-only status check for a queued or active lease (zero history cost)."""
        if lease_id in self._state.leases:
            return {
                "status": "acquired",
                "acquired": True,
                "lease_ttl_seconds": self._state.lease_ttl_seconds,
            }
        if lease_id in self._cancelled_leases:
            return {"status": "cancelled", "acquired": False}
        if lease_id in self._failed_waiters:
            err_type, err_msg = self._failed_waiters[lease_id]
            return {
                "status": "failed",
                "acquired": False,
                "error_type": err_type,
                "error": err_msg,
            }
        if lease_id in self._waiters:
            return {
                "status": "queued",
                "acquired": False,
                "lease_ttl_seconds": self._state.lease_ttl_seconds,
            }
        return {"status": "not_found", "acquired": False}

    @workflow.signal
    def release(self, lease_id: str) -> None:
        """Release all resources associated with `lease_id` (or cancel a waiting acquire)."""
        self._ops += 1
        self._state.lease_expires_at.pop(lease_id, None)
        self._waiter_expires_at.pop(lease_id, None)
        self._failed_waiters.pop(lease_id, None)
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
            # Guard against a release signal arriving before try_acquire.
            self._mark_lease_cancelled(lease_id)
        self._promote_waiters()
        self._update_current_details()

    @workflow.update
    def renew_lease(self, lease_id: str, ttl_seconds: float | None = None) -> bool:
        """Extend the TTL for an active `lease_id` and return whether it is still held."""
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
        self._promote_waiters()
        self._update_current_details()

    @workflow.signal
    def remove_capacity(self, names: list[str]) -> None:
        """Remove resource pools from capacity configuration at runtime.

        Waiters requesting a removed pool see capacity `0` and fail immediately
        with `CapacityReducedError`. Existing held leases remain tracked until
        released or expired.
        """
        self._ops += 1
        for name in names:
            self._state.capacity.pop(name, None)
        self._promote_waiters()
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
            waiter_order=list(self._waiter_queue),
        )
