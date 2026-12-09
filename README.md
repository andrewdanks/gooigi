# Temporal-Luigi

[![CI](https://github.com/andrewdanks/temporal-luigi/actions/workflows/ci.yml/badge.svg)](https://github.com/andrewdanks/temporal-luigi/actions/workflows/ci.yml)
[![Docs](https://github.com/andrewdanks/temporal-luigi/actions/workflows/docs.yml/badge.svg)](https://andrewdanks.github.io/temporal-luigi/)
[![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-blue.svg)](https://www.python.org/downloads/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green.svg)](LICENSE)
[![Typed](https://img.shields.io/badge/typing-typed-brightgreen.svg)](https://typing.python.org/en/latest/spec/distributing.html)

A clean, minimal, well-tested Python re-implementation of Spotify's **Luigi** data orchestration engine backed by **Temporal** (`temporalio`).

This repository demonstrates core **Durable Execution** patterns — Activities, Workflows, Workflow Updates (with validators), Queries, Entity Workflows, Continue-As-New, and Task Queues — through Luigi's familiar `requires()` / `output()` / `run()` mental model.

## Installation

Requires Python **3.12+**.

```bash
uv add temporal-luigi
# or
pip install temporal-luigi
```

## Quick Example

User tasks are plain frozen Python dataclasses with **zero `temporalio` imports**:

```python
import asyncio
from dataclasses import dataclass
from temporalio.testing import WorkflowEnvironment
from temporal_luigi import LocalTarget, LuigiTask, create_worker, run_task


@dataclass(frozen=True)
class Extract(LuigiTask):
    date: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/raw_{self.date}.txt")

    def run(self) -> None:
        self.output().write_text(f"events-{self.date}\n")


@dataclass(frozen=True)
class DailyReport(LuigiTask):
    date: str
    work_dir: str

    def requires(self) -> LuigiTask:
        return Extract(date=self.date, work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/report_{self.date}.txt")

    def run(self) -> None:
        raw = Extract(date=self.date, work_dir=self.work_dir).output().read_text()
        self.output().write_text(f"report({raw.strip()})\n")


async def main() -> None:
    async with (
        await WorkflowEnvironment.start_local() as env,
        create_worker(env.client, task_queue="default"),
    ):
        summary = await run_task(
            env.client,
            DailyReport(date="2026-01-15", work_dir="/tmp/temporal_luigi_demo"),
        )
        print(summary.format_ascii())


asyncio.run(main())
```

### Sample Output

```text
===== Luigi Execution Summary =====

Scheduled 2 tasks of which:
* 2 SUCCEEDED:
    - __main__.DailyReport:3a9c10b4e2f1
    - __main__.Extract:3a9c10b4e2f1

This progress looks :) because there were no failed tasks or missing dependencies

===== Luigi Execution Summary =====
```

While running on a Temporal server, `LuigiDAGWorkflow` also publishes a live Markdown status table and dependency graph directly to the Temporal Web UI's **Current Details** panel (and exposes a live `get_summary` Query).

## Architecture

| Luigi Concept | Temporal Primitive | Module |
|---|---|---|
| `LuigiTask` (`requires`/`output`/`run`) | Plain Python dataclass (zero `temporalio` imports) | `src/temporal_luigi/task.py` |
| Task identity & wire format | `TaskSpec` + deterministic SHA-256 `task_id()` | `src/temporal_luigi/spec.py` |
| User I/O & code execution | `LuigiActivities` (`luigi_is_complete`, `luigi_requires`, `luigi_run`) | `src/temporal_luigi/activities.py` |
| DAG interpreter & diamond dedup | `LuigiDAGWorkflow` (`_in_flight` deduplication + backward pruning) | `src/temporal_luigi/workflow.py` |
| Dynamic `yield` dependencies | `@workflow.update` (`add_dynamic_deps`) + cycle-detecting validator | `src/temporal_luigi/workflow.py` |
| Live progress & ASCII summary | `@workflow.query` (`get_summary`) + `format_execution_summary()` | `src/temporal_luigi/models.py` |
| Global `resources = {"db": 2}` | `ResourceManagerWorkflow` Entity Workflow + Continue-As-New | `src/temporal_luigi/resources.py` |
| Worker routing (`task_queue="gpu"`) | Activity `task_queue` routing across worker pools | `src/temporal_luigi/worker.py` |

## Demo Pipeline & CLI

Run the end-to-end demo pipeline (diamond DAG, idempotent re-run, dynamic `yield`, logical resources, and partial failure isolation) with zero external infrastructure:

```bash
uv run python examples/demo_pipeline.py
```

Or point it at a local Temporal dev server (`temporal server start-dev`) so you can inspect every workflow, update, signal, query, and Current Details table in the Web UI:

```bash
uv run python examples/demo_pipeline.py --target-host localhost:7233
```

Run any task via the CLI (`temporal-luigi` or `python -m temporal_luigi`) in local ephemeral mode:

```bash
uv run temporal-luigi examples.demo_pipeline:DailyReport --local \
  --param date=2026-01-15 \
  --param work_dir=/tmp/temporal_luigi_cli \
  --resource db=2
```

## Design Notes & Limitations

- **JSON-serializable parameters**: Task parameters are serialized into `TaskSpec` (JSON + SHA-256 `task_id()`) so Workflows never import user task classes directly.
- **Idempotency**: `luigi_run` checks `task.complete()` before running user code to guard against retries or concurrent DAG runs.
- **Failure behavior**: `fail_workflow_on_task_error=True` (the default) lets independent sibling branches finish, then fails the workflow with a non-retryable `ApplicationError(type="LuigiDAGFailed")` embedding the `ExecutionSummary` (decoded via `extract_summary_from_error`).
- **Focused scope**: Intentionally omits Luigi's central scheduler daemon, parameter CLI discovery (`luigi.Parameter`), and contrib target wrappers (S3/HDFS/BigQuery) in favor of standard Python dataclasses and Temporal primitives.

## Development

Install all dependency groups (including `dev` and `docs`) with [`uv`](https://docs.astral.sh/uv/):

```bash
uv sync --all-groups
```

Run the full check suite:

```bash
uv run ruff check .
uv run ruff format --check .
uv run mypy src tests examples
uv run pytest --cov=temporal_luigi --cov-report=term-missing
uv run mkdocs build --strict
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for guidelines and [CHANGELOG.md](CHANGELOG.md) for release notes.

## License

MIT — see [LICENSE](LICENSE).
