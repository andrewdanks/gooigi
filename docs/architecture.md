# Architecture

Temporal-Luigi maps each classic Luigi concept onto an idiomatic Temporal durable execution primitive.

## Concept Mapping

| Luigi Concept | Temporal Primitive | Module |
|---|---|---|
| `LuigiTask` (`requires`/`output`/`run`) | Plain Python dataclass (zero `temporalio` imports) | `temporal_luigi.task` |
| Task identity & wire format | `TaskSpec` + deterministic SHA-256 `task_id()` | `temporal_luigi.spec` |
| User I/O & code execution | `LuigiActivities` (`is_complete`, `requires`, `run`) | `temporal_luigi.activities` |
| DAG interpreter & diamond dedup | `LuigiDAGWorkflow` (`_in_flight` deduplication + backward pruning) | `temporal_luigi.workflow` |
| Dynamic `yield` dependencies | `@workflow.update` (`add_dynamic_deps`) + cycle-detecting validator | `temporal_luigi.workflow` |
| Live progress & ASCII summary | `@workflow.query` (`get_summary`, `get_dag_snapshot`) + `format_execution_summary()` | `temporal_luigi.models` |
| Global `resources = {"db": 2}` | `ResourceManagerWorkflow` Entity Workflow + Continue-As-New | `temporal_luigi.resources` |
| Worker routing (`task_queue="gpu"`) | Activity `task_queue` routing across worker pools | `temporal_luigi.worker` |
| Stateless Web UI (`temporal-luigi[ui]`) | Starlette/Uvicorn server reading Temporal Visibility, Queries & Pending Activity Heartbeats | `temporal_luigi.ui` |

## Execution Flow

```mermaid
flowchart TD
    Client["run_task(client, root)"] --> WF["LuigiDAGWorkflow"]
    WF --> Complete["Activity: is_complete"]
    Complete -->|True| Done["ALREADY_DONE (prune upstream)"]
    Complete -->|False| Requires["Activity: requires"]
    Requires --> FanOut["Deduplicated concurrent _ensure(dep)"]
    FanOut --> Acquire["Activity: acquire_resources (optional)"]
    Acquire --> RM["ResourceManagerWorkflow (Entity Workflow)"]
    Acquire --> Run["Activity: run"]
    Run -->|yield deps| Update["Update: add_dynamic_deps (cycle validator)"]
    Update --> WF
    Run -->|finally| Release["Signal: release(lease_id)"]
    Release --> RM
```

## Features, Guarantees & Tradeoffs

Understanding **what Temporal-Luigi guarantees** — and where its deliberate simplifications stop — is essential before running it in production.

### Single-Workflow DAG Interpreter (`LuigiDAGWorkflow`)
- **Purpose**: Coordinate backward pruning, diamond deduplication, cycle validation, and live summaries in one durable workflow with minimal latency and Temporal Action cost.
- **Guarantees**: Every `task_id()` runs at most once **within a single DAG run**, and independent sibling branches always run to completion even if another branch fails. By default (`fail_workflow_on_task_error=True`), any task failure fails the workflow with a non-retryable `ApplicationError(type="LuigiDAGFailed")` carrying both the formatted ASCII summary and the structured `ExecutionSummary` in `details[0]` (extractable via `extract_summary_from_error`).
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

### Dynamic `yield` Dependencies
- **Purpose**: Support runtime-discovered fan-outs and recursive graphs (e.g., dynamic partitions or `Fib(n)`) without static DAG parsing limitations.
- **Guarantees**: `@add_dynamic_deps.validator` rejects cycles read-only before mutating workflow state; yielded tasks share `_in_flight` deduplication and send their `output()` targets directly back into the generator (`a, b = yield [...]`).
- **Caveats**: The parent `run` activity stays open while awaiting yielded dependencies. If the worker restarts mid-yield, `run()` restarts from the top (so pre-`yield` logic must be idempotent). Route parent generator tasks and leaf tasks to separate `task_queue`s if deep fan-ins could exhaust a small worker pool's concurrent activity slots.

### Global Logical Resources (`ResourceManagerWorkflow`)
- **Purpose**: Enforce cluster-wide concurrency limits (`TaskConfig(resources={"postgres": 2, "gpu": 1})`) across independent DAG runs using Temporal's Entity Workflow pattern.
- **Guarantees**: Multi-resource requests are acquired **atomically** (a Mesa-style `while` loop around `workflow.wait_condition()` avoids both multi-resource deadlocks and concurrent wakeup races), `acquire` is idempotent on `lease_id`, over-capacity requests are rejected immediately by `@acquire.validator`, and `continue_as_new(self._state)` keeps history bounded once `workflow.all_handlers_finished()`.
- **Caveats**: Normal task failures and cancellations release leases in `finally:`, but **hard workflow termination** skips `finally:` — production deployments should add lease TTLs / heartbeated leases. Waiting acquirers are not strictly FIFO (large multi-unit requests can be starved by continuous small requests), and a single Entity Workflow is bounded by single-workflow throughput.

### Cascading Merkle-Hashed Target Versioning (`TaskConfig(version=...)`)
- **Purpose**: Solve Luigi's classic "stale target" problem so bumping an upstream task's version automatically invalidates and recomputes downstream outputs while leaving untouched branches `ALREADY_DONE`.
- **Guarantees**: Computes a deterministic SHA-256 Merkle hash over `(task_id, version, upstream_effective_versions)` stored in atomic `.{filename}.luigi-meta.json` sidecars. Fully opt-in: tasks with `version=None` preserve classic $O(1)$ root-only backward pruning.
- **Caveats**: Versioned tasks must evaluate static `requires()` down the DAG before deciding what to prune, and dynamic `yield` dependencies are not included in the pre-run static Merkle hash.

### Execution Model, Retries & Worker Pools
- **Thread-based activities (`asyncio.to_thread`)**: Activities are `async def` so `run` and `acquire_resources` can call Temporal's async `Client.execute_update()`. Blocking user code runs in worker threads to avoid freezing heartbeats or gRPC polling — unlike classic Luigi's multi-process workers, threads share the GIL, cannot be `SIGKILL`ed on timeout/cancellation, and the automatic background heartbeat loop detects worker crashes/OOMs rather than deadlocks inside user `task.run()` code.
- **Typed parameters & canonical JSON wire format**: `TaskSpec` encodes dataclass fields into canonical JSON primitives to cross the Workflow/Activity boundary and compute deterministic SHA-256 `task_id()` hashes, then decodes them back into typed Python values inside Activities, CLI runs, and Web UI triggers. Supported types include JSON primitives (`str`, `int`, `float`, `bool`, `None`), `datetime.date`, `datetime.datetime`, `datetime.time`, `datetime.timedelta`, `Path`, `Enum`, `UUID`, `Decimal`, `Literal`, typed collections (`list`, `tuple`, `set`, `frozenset`, `dict`), nested `@dataclass` values, and duck-typed Pydantic v2 models (no `pydantic` dependency required).
- **Task retries & worker routing**: `run_task(..., max_attempts=1)` defaults to a single attempt so deterministic errors fail fast. Override retries, timeouts, and worker queues per task via `config = TaskConfig(task_queue="gpu", max_attempts=3, ...)` and spin up specialized activity-only workers with `create_worker(client, task_queue="gpu", include_workflows=False)`.
