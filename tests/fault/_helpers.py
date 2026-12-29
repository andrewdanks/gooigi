"""Shared invariant trackers, history measurement, and replay helpers for fault tests."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
import threading
from typing import Any

from temporalio.client import Client, WorkflowHistory
from temporalio.worker import Replayer


class ConcurrencyTracker:
    """Thread-safe tracker for verifying strict resource concurrency invariants."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.active: dict[str, int] = {}
        self.peak: dict[str, int] = {}
        self.total_entries: dict[str, int] = {}

    def enter(self, key: str, units: int = 1) -> int:
        with self._lock:
            cur = self.active.get(key, 0) + units
            self.active[key] = cur
            self.peak[key] = max(self.peak.get(key, 0), cur)
            self.total_entries[key] = self.total_entries.get(key, 0) + 1
            return cur

    def exit(self, key: str, units: int = 1) -> int:
        with self._lock:
            cur = self.active.get(key, 0) - units
            self.active[key] = cur
            return cur

    def reset(self, key: str) -> None:
        with self._lock:
            self.active.pop(key, None)
            self.peak.pop(key, None)
            self.total_entries.pop(key, None)


@dataclass(frozen=True)
class HistoryStats:
    """Recorded Temporal workflow history size and payload metrics."""

    event_count: int
    total_payload_bytes: int
    max_single_payload_bytes: int


async def measure_history_stats(
    client: Client,
    workflow_id: str,
    run_id: str | None = None,
) -> HistoryStats:
    """Inspect a workflow's event count and protobuf payload byte footprint."""
    handle = client.get_workflow_handle(workflow_id, run_id=run_id)
    event_count = 0
    total_bytes = 0
    max_single = 0
    async for ev in handle.fetch_history_events():
        event_count += 1
        ev_bytes = ev.ByteSize()
        total_bytes += ev_bytes
        if ev_bytes > max_single:
            max_single = ev_bytes
    return HistoryStats(
        event_count=event_count,
        total_payload_bytes=total_bytes,
        max_single_payload_bytes=max_single,
    )


async def replay_workflow_from_env(
    client: Client,
    workflow_id: str,
    workflows: Sequence[type[Any]],
    *,
    run_id: str | None = None,
) -> int:
    """Fetch a live/closed workflow history and verify determinism via Temporal Replayer."""
    handle = client.get_workflow_handle(workflow_id, run_id=run_id)
    events = [ev async for ev in handle.fetch_history_events()]
    history = WorkflowHistory(workflow_id=workflow_id, events=events)
    replayer = Replayer(workflows=list(workflows))
    await replayer.replay_workflow(history)
    return len(events)
