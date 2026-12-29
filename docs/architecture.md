# Architecture

Gooigi maps classic Luigi's target-driven programming model onto Temporal's durable execution primitives. User task code always runs inside Temporal Activities; graph orchestration runs inside deterministic Temporal Workflows.

## Concept Mapping

| Luigi Concept | Gooigi / Temporal Primitive | Module |
|---|---|---|
| `Task`, `ExternalTask`, `WrapperTask` | Frozen Python dataclasses (zero `temporalio` imports) | `gooigi.task` |
| `significant=False` parameter | `param(significant=False)` metadata excluded from `task_id()` | `gooigi.task`, `gooigi.spec` |
| `Target` (`LocalTarget`, cloud targets) | `Target`, atomic `LocalTarget`, `FsspecTarget` (`gooigi[storage]`) | `gooigi.task` |
| Task identity & wire format | `TaskSpec` + canonical JSON codec + SHA-256 `task_id()` | `gooigi.spec`, `gooigi.codec` |
| User I/O & code execution | `GooigiActivities` (`is_complete`, `requires`, `run`, `acquire_resources`) | `gooigi.activities` |
| DAG interpreter & diamond dedup | `DAGWorkflow` (`_in_flight` map + backward pruning) | `gooigi.workflow` |
| Dynamic `yield` dependencies | Slot-releasing yield waves (`RunResult` + `PENDING_DYNAMIC` + cycle check) | `gooigi.workflow` |
| Live progress & execution summary | `@workflow.query` (`get_summary`, `get_dag_snapshot`) + `format_execution_summary()` | `gooigi.models` |
| Global `resources = {"db": 2}` | `ResourceManagerWorkflow` Entity Workflow (FIFO + Lease TTL + Continue-As-New) | `gooigi.resources` |
| Worker routing (`task_queue="gpu"`) | Activity `task_queue` routing across dedicated worker pools | `gooigi.worker`, `gooigi.cli` |
| Recurring runs & backfills | `schedule_task()` (Temporal Schedules) & `BackfillWorkflow` (`run_backfill()` / `start_backfill_workflow()`) | `gooigi.worker`, `gooigi.backfill` |
| Stateless Web UI| Starlette/Uvicorn server reading Temporal Visibility, Queries & Heartbeats | `gooigi.ui` |

## Execution Flow

```mermaid
flowchart TD
    Client["run_task(client, root)"] --> WF["DAGWorkflow"]
    WF --> Complete["Activity: is_complete"]
    Complete -->|True| Done["ALREADY_DONE (prune upstream)"]
    Complete -->|False| Requires["Activity: requires"]
    Requires --> FanOut["Deduplicated concurrent _ensure(dep)"]
    FanOut --> Acquire["Activity: acquire_resources (optional)"]
    Acquire --> RM["ResourceManagerWorkflow (Entity Workflow)"]
    Acquire --> Run["Activity: run"]
    Run -->|"RunResult(done=False, deps)"| ReleaseYield["Release slot & lease (PENDING_DYNAMIC)"]
    ReleaseYield --> WF
    Run -->|"verify_complete=True"| Verify["Post-run complete() check"]
    Run -->|"finally shielded"| Release["Signal: release(lease_id)"]
    Release --> RM
```

## Where State Lives

Gooigi does **not** run or require its own metadata database (no Postgres, MySQL, or SQLite to provision or migrate). All state is split across two systems you already operate:

| State | Where It Lives | Notes |
|---|---|---|
| Live DAG progress, task statuses, heartbeats, checkpoints | Temporal Workflow & Activity state | Queried directly via `@workflow.query` and activity heartbeats |
| Global resource leases & FIFO waiters | `ResourceManagerWorkflow` (Temporal) | Durable Entity Workflow with automatic Continue-As-New |
| Past run list, completed/failed DAG graphs, tracebacks | Temporal Visibility & Event History | Read on demand by the stateless `gooigi ui` server |
| Task completeness (`ALREADY_DONE`) | Your `Target` storage (`Target.exists()`) | Decoupled from Temporal history — deleting an output triggers recomputation |

**Operational tradeoffs to keep in mind:**

- **History retention**: `gooigi ui` only shows completed or failed runs within your Temporal namespace's retention window (typically 7–90 days, unless Temporal Archival is enabled). Expiring old workflow history never breaks target-driven completeness.
- **Long-term task analytics**: Temporal Visibility is designed for filtering workflow runs by status, time, and workflow ID — not ad-hoc SQL queries across months of individual task durations. For long-term metrics, export telemetry (Prometheus/OpenTelemetry) from workers rather than adding a metadata DB.

## Guarantees, Failure Modes & Tradeoffs

Understanding what Gooigi guarantees — and where its deliberate boundaries lie — helps you design pipelines that behave predictably under retries, crashes, and scale.

### 1. Single-Workflow DAG Interpreter (`DAGWorkflow`)

- **Guarantees**: Every `task_id()` runs at most once **within a single DAG workflow**. Independent sibling branches continue to completion even when another branch fails. When `fail_workflow_on_task_error=True` (the default), any failed task fails the workflow with a non-retryable `ApplicationError(type="DAGFailed")` carrying both the formatted execution summary and the structured `ExecutionSummary` in `details[0]` (extractable with `extract_summary_from_error`).
- **Temporal UI summary capping**: Workflow Current Details Markdown tables are capped at 100 tasks / 100 edges so large DAGs never bloat Temporal's mutable state; the full graph remains available via `get_dag_snapshot` and the Gooigi Web UI.
- **Scale & deduplication limits**:
  - `_in_flight` deduplicates within one `DAGWorkflow` execution, **not** across two separate concurrent DAG runs targeting overlapping tasks. Pass `deduplicate=True` to `run_task()` for same-root workflow-ID deduplication, make task `run()` idempotent with atomic target writes, or guard shared tables via `resources`.
  - At ~15–25 history events per task, a single `DAGWorkflow` approaches Temporal's 50,000-event history limit around **1,500–2,500 tasks**. Larger pipelines should partition work into separate DAG runs (e.g., via `BackfillWorkflow` / `run_backfill()`).

### 2. Activity Idempotency & Post-`run()` Verification

- **Pre-run check**: Before executing `task.run()`, the `run` activity re-checks `task.complete()`, skipping work if the expected output already exists (for example after a retry or concurrent run).
- **Post-run verification (`verify_complete=True`)**: By default, once `task.run()` finishes (and `task.output()` is not `None` or `complete()` is overridden), Gooigi verifies `task.complete()` and raises a **non-retryable** `ApplicationError(type="IncompleteTargetError")` if the target is still missing. This catches silent bugs where `run()` exits cleanly without writing its output instead of letting downstream tasks fail later with confusing errors. Set `TaskConfig(verify_complete=False)` to opt out for side-effect-only tasks.
- **Fail-fast error types**: Pass `TaskConfig(non_retryable_error_types=["ValueError", "KeyError"])` to skip Temporal retries on deterministic validation or schema errors.

### 3. Heartbeat Checkpoints & Auto-Heartbeating

- **How it works**: `set_checkpoint()`, `set_status_message()`, and `set_progress_percentage()` record payloads via `activity.heartbeat()`. On retry, `get_last_checkpoint()` hydrates the latest persisted checkpoint from `activity.info().heartbeat_details`.
- **Automatic background heartbeating (`auto_heartbeat=True`)**: By default, Gooigi runs a background heartbeat loop while `task.run()` executes so worker crashes and OOMs are detected within `heartbeat_timeout_seconds`.
  - **Caveat**: Automatic heartbeating proves the worker *process* is alive, not that a synchronous thread inside `task.run()` is making progress. For tasks that explicitly call `set_progress_percentage()` or `set_checkpoint()` on every iteration and want deadlocked threads to trigger a heartbeat timeout, set `TaskConfig(auto_heartbeat=False)`.
- **Best-effort semantics**: Temporal SDK Core throttles heartbeats asynchronously (up to `min(heartbeat_timeout * 0.8, 60s)`). Treat `set_checkpoint()` as an at-least-once cursor for **idempotent** batch work with small payloads (well below Temporal's 2 MB limit), not a transactional commit log.

### 4. Dynamic `yield` Dependencies & `async def` Tasks

- **Slot and lease release**: When a sync or `async def` generator `run()` yields unmet tasks, the activity closes the generator and returns `RunResult(done=False, yielded_deps=..., progress=...)`, immediately releasing both the Temporal worker slot and any held `ResourceManagerWorkflow` lease (`PENDING_DYNAMIC`).
- **Cycle checks and wave limits**: `DAGWorkflow` rejects cyclic dynamic yields before scheduling, deduplicates yielded tasks through `_in_flight`, carries `set_checkpoint()` state across yield waves, and bounds total waves with `DAGRunInput.max_dynamic_waves` (default `100`).
- **Re-entry rule**: Matching classic Luigi, code before a `yield` re-executes when the task resumes after newly yielded dependencies complete. Keep pre-`yield` logic deterministic and idempotent, or guard expensive setup with `get_last_checkpoint()`.

### 5. Global Logical Resources

`ResourceManagerWorkflow` implements Temporal's Entity Workflow pattern to enforce cluster-wide concurrency limits across all DAG runs:

- **Atomic multi-resource acquisition**: Requesting `{"postgres": 2, "gpu": 1}` acquires all units atomically or waits — preventing multi-resource deadlocks.
- **FIFO fairness**: Waiters are tracked in an ordered per-resource queue so a continuous stream of small 1-unit requests cannot starve a waiting multi-unit request.
- **Fenced lease TTLs & renewal**: Leases carry a configurable `lease_ttl_seconds` (default `3600s`) and are periodically renewed via the `renew_lease` update. If a lease expires or is revoked while a task is running, `DAGWorkflow` cancels and fails the running activity with `ResourceLeaseLost` rather than allowing overlap (long-running synchronous `run()` loops should poll `self.is_cancelled()` to abort promptly). Even if a DAG workflow is hard-terminated, expired leases are automatically reaped so capacity cannot leak permanently.
- **Safe Continue-As-New under contention**: `ResourceManagerWorkflow` uses a synchronous, non-blocking `try_acquire` Update paired with read-only `check_lease` Query polling (zero in-flight update slots held open), persisting active leases, FIFO waiter order, and failure tombstones cleanly across Continue-As-New generations.
- **Throughput ceiling**: Because a single Entity Workflow processes updates sequentially, very high acquisition rates (> tens of leases/sec) should shard pools into separate `ResourceManagerWorkflow` IDs (e.g., `rm-warehouse`, `rm-gpu`).

### 6. Durable Backfills

- `run_backfill()` and `start_backfill_workflow()` (plus `gooigi backfill`) orchestrate partition DAGs inside a server-side `BackfillWorkflow` executing child `DAGWorkflow` runs with bounded concurrency (`asyncio.Semaphore`).
- Because orchestration runs inside Temporal, disconnecting a CLI client or pressing `Ctrl+C` does **not** cancel or corrupt the backfill. Use `gooigi backfill --detach` to return immediately, `gooigi backfills list/inspect` or the **Backfills** tab in `gooigi ui` to monitor progress, and `gooigi backfills cancel` to cancel active child DAGs cleanly (`ParentClosePolicy.REQUEST_CANCEL`).
- Duplicate `task_id()` entries are deduplicated before scheduling, and child failures are isolated in `BackfillStatus.results` so sibling partitions finish normally (re-running with `deduplicate=True` skips already-completed partitions as `ALREADY_DONE` and retries only failed ones).
- **Scale note**: `BackfillWorkflow` rotates automatically via Continue-As-New every `continue_as_new_batch_size` (default `500`) partitions and compacts `BackfillStatus.results` past 2,000 outcomes. Keep individual backfills under ~2,000–3,000 partitions to stay safely below Temporal's 2 MB payload limit on `BackfillInput` / `BackfillStatus`.

### 7. Target Versioning

- **Pure-Python DAG hashing**: `task.fingerprint()` walks the static `requires()` graph in Python and returns a short SHA-256 hex digest (default 12 characters) combining this task's `task_id()` and its sorted upstream fingerprints. Declare version strings as ordinary dataclass fields (`version: str = "1"`) and embed `self.fingerprint()` in `output()` paths, S3 keys, or table names.
- **Zero sidecars, $O(1)$ root pruning**: Because the version hash is part of the target path itself, `DAGWorkflow` does not need sidecar files, extra `Target` methods, or pre-run version-resolution activities. Bumping an upstream field produces new downstream target paths automatically while leaving untouched branches `ALREADY_DONE` and preserving prior version outputs side by side.
- **Caveats**: `fingerprint()` covers static `requires()` graphs only (dynamic `yield` dependencies are discovered at runtime) and requires synchronous `requires()`.

### 8. Execution Model

- `GooigiActivities` are `async def` activities.
- `async def` task methods (`run`, `requires`, `complete`, and async `Target` checks) run directly on the worker's `asyncio` event loop.
- Synchronous task methods run in worker threads via `asyncio.to_thread()` so blocking I/O does not stall heartbeats or Temporal gRPC polling.
- Threads within one worker process share memory and the Python GIL and cannot be `SIGKILL`ed on timeout. Scale CPU-bound Python work horizontally with multiple worker OS processes/containers, and isolate non-thread-safe or killable external tools with `subprocess.run(..., timeout=...)`.

## Limitations

- **Single-DAG history limit (~50k events)**: One `DAGWorkflow` comfortably fits ~1,500–2,500 tasks before approaching Temporal's 50,000-event limit; split larger backfills across separate workflows with `run_backfill()`.
- **Single-DAG deduplication**: `_in_flight` deduplicates tasks within one `DAGWorkflow` run, not across two separate concurrent DAG runs targeting overlapping tasks. Keep `run()` idempotent and use atomic target writes or `resources` locks when concurrent schedules can overlap.
- **Thread-based sync execution (`asyncio.to_thread`)**: `async def` task methods run natively on the worker event loop, while synchronous methods run in worker threads (sharing the GIL and unable to `SIGKILL` hung threads). Scale CPU-bound Python horizontally with multiple worker processes and set explicit I/O timeouts (or use `subprocess.run(..., timeout=...)` for external CLIs).
- **Scheduled partition injection (`logical_date_param`)**: `schedule_task()` serializes task parameters at schedule creation time, unless you pass `logical_date_param` (for example `logical_date_param="date"`), which injects each fire's `TemporalScheduledStartTime` into the root task at workflow start.
- **Static-graph fingerprinting**: `Task.fingerprint()` hashes the static `requires()` graph (synchronous `requires()` only); dynamic `yield` dependencies are discovered at runtime and are not part of the pre-run fingerprint.
