# Contributing to Gooigi

Thanks for your interest in contributing! This guide covers local setup, code quality checks, and submitting changes.

## Development Setup

This project uses [`uv`](https://docs.astral.sh/uv/) for dependency management and Python 3.12+.

```bash
uv sync --all-groups
```

## Running Checks Locally

All checks run automatically in CI on every pull request. Please run them locally before submitting:

```bash
# Lint and formatting check
uv run ruff check .
uv run ruff format --check .

# Strict static type checking
uv run mypy src tests examples

# Full test suite with coverage (uses Temporal's embedded local server — no Docker needed)
uv run pytest --cov=gooigi --cov-report=term-missing

# Documentation build (strict mode catches broken links/docstrings)
uv run zensical build --clean --strict
```

To auto-format code:

```bash
uv run ruff format .
uv run ruff check --fix .
```

To preview documentation locally with live reload:

```bash
uv run zensical serve
```

## Design Principles

1. **Zero `temporalio` imports in `task.py`**: Pipeline authors should write plain Python dataclasses without worrying about Temporal replay determinism.
2. **Deterministic Workflows**: All user I/O and task instantiation happens inside Activities (`activities.py`), never inside Workflows (`workflow.py`, `resources.py`).
3. **Self-contained tests**: All tests should run cleanly against `WorkflowEnvironment.start_local()` with no external infrastructure required.

## Pull Requests

- Keep PRs focused and include tests for new behavior or bug fixes.
- Update `CHANGELOG.md` under `[Unreleased]` for user-visible changes.
- Ensure `ruff`, `mypy`, `pytest`, and `zensical build --clean --strict` all pass.
