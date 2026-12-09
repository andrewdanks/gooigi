# Temporal-Luigi

A clean, minimal, well-tested Python re-implementation of Spotify's **Luigi** data orchestration engine backed by **Temporal** (`temporalio`).

This repository demonstrates core **Durable Execution** patterns — Activities, Workflows, Workflow Updates (with validators), Queries, Entity Workflows, Continue-As-New, Activity Heartbeats, and Task Queues — through Luigi's familiar `requires()` / `output()` / `input()` / `run()` mental model.

## Architecture

| Luigi Concept | Temporal Primitive | Module |
|---|---|---|
| `LuigiTask` (`requires`/`output`/`input`/`run`) | Plain Python `@dataclass` (zero `temporalio` imports) | `src/temporal_luigi/task.py` |
| Task identity & wire format | `TaskSpec` + deterministic SHA-256 `task_id()` | `src/temporal_luigi/spec.py` |
| User I/O & code execution | `LuigiActivities` (`is_complete`, `requires`, `run`) | `src/temporal_luigi/activities.py` |
| DAG interpreter & diamond dedup | `LuigiDAGWorkflow` (`_in_flight` deduplication + backward pruning) | `src/temporal_luigi/workflow.py` |
| Dynamic `yield` dependencies | `@workflow.update` (`add_dynamic_deps`) + cycle-detecting validator | `src/temporal_luigi/workflow.py` |
| Live progress & ASCII summary | `@workflow.query` (`get_summary`), `set_current_details()`, & heartbeats | `src/temporal_luigi/models.py` |
| Global `resources = {"db": 2}` | `ResourceManagerWorkflow` Entity Workflow + Continue-As-New | `src/temporal_luigi/resources.py` |
| Worker routing (`task_queue="gpu"`) | Activity `task_queue` routing across worker pools | `src/temporal_luigi/worker.py` |

## Quickstart

Install dependencies with [`uv`](https://docs.astral.sh/uv/):

```bash
uv sync
```

Run the full test suite (zero external infrastructure required — uses `WorkflowEnvironment.start_local()`):

```bash
uv run pytest
```

Run the end-to-end demo pipeline locally:

```bash
uv run python examples/demo_pipeline.py
```

Or connect to a local Temporal dev server (`temporal server start-dev`) so you can inspect every workflow, activity summary, live Current Details table, Update, Signal, and Query in the Web UI (`http://localhost:8233`):

```bash
uv run python -m examples.demo_pipeline --target-host localhost:7233
```

Run a task via the CLI in local ephemeral mode:

```bash
uv run temporal-luigi examples.demo_pipeline:DailyReport --local \
  --param date=2026-01-15 \
  --param work_dir=/tmp/temporal_luigi_cli \
  --resource db=2
```

## Supported Luigi Features

* **Declarative DAGs (`requires()` / `output()` / `input()` / `complete()` / `run()`)**: Supports single, `list`, and `dict` dependencies/targets; `self.input()` mirrors `self.requires()` with upstream `output()` targets.
* **Atomic `LocalTarget` writes**: `write_text()`, `write_json()`, and `temporary_path()` write to a temp sibling file and atomically `os.replace()` on completion.
* **Backward traversal & pruning**: Already-complete tasks are marked `ALREADY_DONE` without traversing or executing upstream dependencies.
* **Diamond dependency deduplication**: Shared upstream tasks run at most once per DAG execution (even across recursive dynamic `yield` graphs like `Fib(n)`).
* **Dynamic `yield` dependencies**: Generator `run()` methods can yield a single task, list, or dict mid-execution; yielded dependencies return their `output()` targets directly (`a_out, b_out = yield [...]`), and cycles are rejected deterministically by the Workflow Update validator.
* **Global logical resources**: `config = TaskConfig(resources={"db": 2, "gpu": 1})` enforced atomically across concurrent runs by `ResourceManagerWorkflow` with Continue-As-New.
* **Per-task execution policies (`TaskConfig`)**: Configure `task_queue`, `resources`, `version`, `max_attempts`, `timeout_seconds`, `heartbeat_timeout_seconds`, `retry_initial_interval_seconds`, and `retry_backoff_coefficient` via a frozen `TaskConfig` on any `LuigiTask` subclass without colliding with user parameter names.
* **Live status, progress & checkpoint/resume**: `self.set_status_message(...)`, `self.set_progress_percentage(...)`, and `self.set_checkpoint(...)` flow into Temporal Activity Heartbeat details with zero event-history bloat, and retries can resume mid-work via `self.get_last_progress()` / `self.get_last_checkpoint()`.
* **Cascading Merkle-hashed target versioning**: Set `config = TaskConfig(version="1")` on `LuigiTask` subclasses to compute deterministic Merkle hashes across `(task_id, version, upstream_versions)` stored in sibling `.luigi-meta.json` sidecars — bumping an upstream version automatically invalidates and recomputes downstream dependents while untouched branches stay `ALREADY_DONE`.
* **Fault isolation & Luigi ASCII summary**: Independent sibling branches finish even if a branch fails. By default (`fail_workflow_on_task_error=True`), failed DAGs fail the Temporal workflow with a non-retryable `ApplicationError` carrying both the formatted ASCII summary box and structured `ExecutionSummary` payload.

## Extra Capabilities & Reliability Over Classic Luigi

* **Durable crash recovery**: If the orchestrator crashes mid-DAG, Temporal replays workflow state and resumes from the exact point in the DAG without losing in-flight state or restarting completed tasks.
* **No fragile central scheduler (`luigid`)**: Durable state lives in Temporal's event history rather than an in-memory Python daemon.
* **Heterogeneous worker pools**: Route heavy tasks to dedicated workers (`task_queue="gpu"`) while orchestration and lightweight tasks run elsewhere.
* **Durable exponential retries & heartbeats**: Activity retries survive worker restarts, OOM kills, and network partitions; `run` also re-checks `task.complete_for_version()` as a version-aware idempotency guard before executing user code.
* **Rich Temporal Web UI observability**: Every activity is labeled with `TaskSpec.display_name()`, workflow overview pages render a live Markdown status table and dependency list via `workflow.set_current_details()`, and failed DAGs surface red in the UI with the full Luigi summary box.
* **Unbounded resource manager history**: `ResourceManagerWorkflow` uses Continue-As-New after `workflow.all_handlers_finished()` so global semaphores run indefinitely without history bloat.

## Not Supported & Production Tradeoffs

This codebase is intentionally compact and readable for learning and blog excerpts. Key limitations to consider before production adoption:

* **No cross-DAG global deduplication**: `_in_flight` deduplicates within one `LuigiDAGWorkflow` run. Two concurrent DAG workflows targeting the same unfinished task can race (though `run`'s `complete_for_version()` guard avoids re-running once the first finishes). Global in-flight dedup would require a task-lock Entity Workflow or workflow-per-task (note: Child Workflows do not yet support `WorkflowIdConflictPolicy.USE_EXISTING` — see [temporalio/features#558](https://github.com/temporalio/features/issues/558)).
* **Single-workflow event history limit (~50k events)**: At ~15–25 history events per task, a single `LuigiDAGWorkflow` tops out around ~1,500–2,500 tasks. Very large DAGs should split sub-DAGs into Child Workflows and/or combine `is_complete` + `requires` into Local Activities.
* **Thread-based activity execution (`asyncio.to_thread`)**: Used so `run` can call Temporal's async `Client` for dynamic `yield` Updates. Unlike classic Luigi's multi-process workers, Python threads share the GIL, cannot be `SIGKILL`ed on timeout/cancellation, and an automatic background heartbeat loop will not detect a true deadlock inside user `task.run()` code.
* **Dynamic `yield` holds an activity slot**: While awaiting yielded dependencies, the parent `run` activity remains occupied; large fan-ins on the same task queue risk worker-slot exhaustion if parent and leaf tasks share a small worker pool.
* **Resource leases on hard workflow termination**: Normal task failures and cancellations release leases in `finally:`, but forcibly terminating a `LuigiDAGWorkflow` skips `finally:`. Production deployments should add lease TTLs / heartbeated leases in `ResourceManagerWorkflow` and a FIFO/priority queue to prevent starvation.
* **No built-in `RangeDaily` / target-scanning backfills or cloud targets**: Temporal Schedules & Backfills trigger by calendar windows rather than scanning targets for missing files (though writing a 10-line `RangeDaily` `LuigiTask` on top of Temporal-Luigi works seamlessly). Cloud targets (`S3Target`, `GCSTarget`, SQL targets) can be implemented by subclassing `Target`.
* **No `WrapperTask`, `ExternalTask`, `significant=False` params, or post-`run()` `complete()` check**: Omitted to keep the core engine minimal.
