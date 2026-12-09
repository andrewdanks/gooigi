# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.1.0] - 2026-12-08

### Added
- Core Luigi abstractions (`LuigiTask`, `Target`, `LocalTarget`) with zero `temporalio` imports.
- Deterministic `TaskSpec` serialization with SHA-256 `task_id()` and concise `display_name()`.
- `LuigiDAGWorkflow` durable DAG interpreter supporting backward pruning, diamond deduplication, fault isolation, live `get_summary` Query, and Temporal Web UI Current Details Markdown tables.
- Dynamic `yield` dependency support via `@workflow.update` (`add_dynamic_deps`) with cycle-detecting validator and automatic Activity heartbeating.
- `ResourceManagerWorkflow` Entity Workflow for global logical resource limits with atomic multi-resource acquisition, idempotent leases, and automatic Continue-As-New.
- Worker helpers (`create_worker`, `ensure_resource_manager`, `run_task`, `extract_summary_from_error`) and specialized activity-only worker pool routing via `task_queue`.
- Nostalgic Luigi ASCII execution summary formatter (`ExecutionSummary.format_ascii()`).
- CLI runner (`temporal-luigi` and `python -m temporal_luigi`) with `--local` ephemeral mode.
