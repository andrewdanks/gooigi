# Architecture

Gooigi maps each classic Luigi concept onto an idiomatic Temporal durable execution primitive.

## Concept Mapping

| Luigi Concept | Temporal Primitive | Module |
|---|---|---|
| `Task` (`requires`/`output`/`run`) | Plain Python dataclass (zero `temporalio` imports) | `gooigi.task` |
| Task identity & wire format | `TaskSpec` + deterministic SHA-256 `task_id()` | `gooigi.spec` |
| User I/O & code execution | `GooigiActivities` (`is_complete`, `requires`, `run`) | `gooigi.activities` |
| DAG interpreter & diamond dedup | `DAGWorkflow` (`_in_flight` deduplication + backward pruning) | `gooigi.workflow` |
| Dynamic `yield` dependencies | Slot-releasing yield waves (`RunResult` + `PENDING_DYNAMIC` + cycle validation) | `gooigi.workflow` |
| Live progress & ASCII summary | `@workflow.query` (`get_summary`, `get_dag_snapshot`) + `format_execution_summary()` | `gooigi.models` |
| Global `resources = {"db": 2}` | `ResourceManagerWorkflow` Entity Workflow + Continue-As-New | `gooigi.resources` |
| Worker routing (`task_queue="gpu"`) | Activity `task_queue` routing across worker pools | `gooigi.worker` |
| Stateless Web UI (`gooigi[ui]`) | Starlette/Uvicorn server reading Temporal Visibility, Queries & Pending Activity Heartbeats | `gooigi.ui` |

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
    Run -->|RunResult(done=False, deps)| ReleaseYield["Release slot & resource lease (PENDING_DYNAMIC)"]
    ReleaseYield --> WF
    Run -->|finally| Release["Signal: release(lease_id)"]
    Release --> RM
```

## Features, Guarantees & Tradeoffs

Understanding **what Gooigi guarantees** — and where its deliberate simplifications stop — is essential before running it in production.

### Single-Workflow DAG Interpreter (`DAGWorkflow`)
- **Purpose**: Coordinate backward pruning, diamond deduplication, cycle validation, and live summaries in one durable workflow with minimal latency and Temporal Action cost.
- **Guarantees**: Every `task_id()` runs at most once **within a single DAG run**, and independent sibling branches always run to completion even if another branch fails. By default (`fail_workflow_on_task_error=True`), any task failure fails the workflow with a non-retryable `ApplicationError(type="DAGFailed")` carrying both the formatted ASCII summary and the structured `ExecutionSummary` in `details[0]` (extractable via `extract_summary_from_error`).
- **Caveats**:
    - `_in_flight` deduplicates within one workflow, not *in-flight* across two separate concurrent DAG runs. (Modeling every task as a Child Workflow would still lack `WorkflowIdConflictPolicy.USE_EXISTING` — see [temporalio/features#558](https://github.com/temporalio/features/issues/558) — and Temporal's Relationship Viewer is strictly single-parent tree-based rather than diamond-DAG-based.)
    - At ~15–25 history events per task, a single workflow hits Temporal's 50,000-event limit around ~1,500–2,500 tasks. Larger DAGs should split sub-DAGs into Child Workflows or combine `is_complete`/`requires` into Local Activities.

### Activity Idempotency
- **Purpose**: Prevent duplicate work when Temporal retries an activity after a crash or when concurrent DAGs race on the same task.
- **Guarantees**: `run` re-checks `task.complete_for_version()` before invoking `task.run()`, skipping execution if the expected output already exists.
- **Caveats**: `run` does not re-check `complete()` *after* `task.run()` returns; because users supply their own `Target` implementations (S3, GCS, databases, etc.), ensuring target writes are atomic is the `Target`'s responsibility.

### Heartbeat Checkpoints (`set_checkpoint()` / `get_last_checkpoint()`)
- **Purpose**: Provide a zero-infrastructure resume bookmark for long-running idempotent batch tasks (e.g., surviving spot-instance preemption or worker deploys) and surface live progress in the UI without adding workflow history events.
- **Guarantees**: Once a `RecordActivityTaskHeartbeat` RPC reaches Temporal Server, Temporal durably stores the payload in workflow mutable state and delivers it to the next retry via `activity.info().heartbeat_details`.

!!! warning "Best-effort bookmarks, not transactional commits"
    `activity.heartbeat()` is **asynchronous and throttled** by Temporal SDK Core (up to `min(heartbeat_timeout * 0.8, 60s)`). If a worker crashes or raises before the next throttled flush lands on the server, progress since the previous flush is lost. Only use heartbeat checkpoints with **idempotent** chunked work and **small cursors** (a few KB, well below Temporal's 2 MB payload limit) — never accumulating full datasets or non-idempotent side effects. If you need strict per-step durability, split steps into separate Activities or a Child Workflow with Continue-As-New.

### Dynamic `yield` Dependencies & `async def` Tasks
- **Purpose**: Support runtime-discovered fan-outs and recursive graphs (e.g., dynamic partitions or `Fib(n)`) without static DAG parsing limitations, with both synchronous (`def`) and asynchronous (`async def`) task methods (`run`, `requires`, `complete`, and `Target` checks).
- **Guarantees**: When a sync or async generator `run()` yields unmet dependencies, the activity closes the generator and returns `RunResult(done=False, yielded_deps=..., progress=...)` immediately — releasing **both** the Temporal worker activity slot and any held `ResourceManagerWorkflow` lease while marking the parent `PENDING_DYNAMIC`. `DAGWorkflow` validates against cycles before scheduling, deduplicates yielded tasks via `_in_flight`, carries `set_checkpoint()` / progress durably across yield waves, and fast-forwards already-resolved yields on resume (sending back their `output()` targets via `a, b = yield [...]`).
- **Caveats**: Matching classic Luigi, code before a `yield` re-executes on resume after newly yielded dependencies finish (so pre-`yield` logic should be idempotent, deterministic, or guarded via `get_last_checkpoint()` / an upstream task). `DAGRunInput.max_dynamic_waves` (default `100`) bounds yield waves to catch accidental non-deterministic infinite yields.

### Global Logical Resources (`ResourceManagerWorkflow`)
- **Purpose**: Enforce cluster-wide concurrency limits (`TaskConfig(resources={"postgres": 2, "gpu": 1})`) across independent DAG runs using Temporal's Entity Workflow pattern.
- **Guarantees**: Multi-resource requests are acquired **atomically** (a Mesa-style `while` loop around `workflow.wait_condition()` avoids both multi-resource deadlocks and concurrent wakeup races), `acquire` is idempotent on `lease_id`, over-capacity requests are rejected immediately by `@acquire.validator`, and `continue_as_new(self._state)` keeps history bounded once `workflow.all_handlers_finished()`.
- **Caveats**: Normal task failures and cancellations release leases in `finally:`, but **hard workflow termination** skips `finally:` — production deployments should add lease TTLs / heartbeated leases. Waiting acquirers are not strictly FIFO (large multi-unit requests can be starved by continuous small requests), and a single Entity Workflow is bounded by single-workflow throughput.

### Cascading Merkle-Hashed Target Versioning (`TaskConfig(version=...)`)
- **Purpose**: Solve Luigi's classic "stale target" problem so bumping an upstream task's version automatically invalidates and recomputes downstream outputs while leaving untouched branches `ALREADY_DONE`.
- **Guarantees**: Computes a deterministic SHA-256 Merkle hash over `(task_id, version, upstream_effective_versions)` stored in atomic `.{filename}.gooigi-meta.json` sidecars. Fully opt-in: tasks with `version=None` preserve classic $O(1)$ root-only backward pruning.
- **Caveats**: Versioned tasks must evaluate static `requires()` down the DAG before deciding what to prune, and dynamic `yield` dependencies are not included in the pre-run static Merkle hash.

### Execution Model, Retries & Worker Pools
- **Sync & `async def` activity execution**: `GooigiActivities` are `async def` activities. `async def` task methods (`run`, `requires`, `complete`, and async `Target` checks) run natively on the worker's `asyncio` event loop; blocking synchronous user code runs in worker threads via `asyncio.to_thread` to avoid freezing heartbeats or gRPC polling. Unlike classic Luigi's multi-process workers, threads share the GIL, cannot be `SIGKILL`ed on timeout/cancellation, and the automatic background heartbeat loop detects worker crashes/OOMs rather than deadlocks inside user `task.run()` code.
- **Typed parameters & canonical JSON wire format**: `TaskSpec` encodes dataclass fields into canonical JSON primitives to cross the Workflow/Activity boundary and compute deterministic SHA-256 `task_id()` hashes, then decodes them back into typed Python values inside Activities, CLI runs, and Web UI triggers. Supported types include JSON primitives (`str`, `int`, `float`, `bool`, `None`), `datetime.date`, `datetime.datetime`, `datetime.timedelta`, `Path`, `Enum`, `list`, `tuple`, `dict`, `T | None`, and nested `@dataclass` values.
- **Task retries & worker routing**: `run_task(..., max_attempts=1)` defaults to a single attempt so deterministic errors fail fast. Override retries, timeouts, and worker queues per task via `config = TaskConfig(task_queue="gpu", max_attempts=3, ...)` and spin up specialized activity-only workers with `create_worker(client, task_queue="gpu", include_workflows=False)`.
