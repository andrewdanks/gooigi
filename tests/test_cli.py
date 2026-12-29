"""Tests for the `gooigi` CLI runner."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from pathlib import Path

import pytest

from gooigi import LocalTarget, Task, TaskConfig, __version__
from gooigi.cli import (
    build_backfill_parser,
    build_parser,
    build_root_parser,
    build_schedule_parser,
    build_ui_parser,
    build_worker_parser,
    main,
)


@dataclass(frozen=True)
class CliOkTask(Task):
    out_file: str
    count: int = 1
    config = TaskConfig(resources={"db": 1})

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def run(self) -> None:
        self.output().write_text(f"ok:{self.count}")


@dataclass(frozen=True)
class CliFailTask(Task):
    reason: str = "boom"

    def run(self) -> None:
        raise RuntimeError(self.reason)


class CliEnv(StrEnum):
    DEV = "dev"
    PROD = "prod"


@dataclass(frozen=True)
class CliTypedDateTask(Task):
    out_file: Path
    run_date: date
    ts: datetime
    window: timedelta = timedelta(minutes=15)
    env: CliEnv = CliEnv.DEV

    def output(self) -> LocalTarget:
        return LocalTarget(str(self.out_file))

    def run(self) -> None:
        assert isinstance(self.out_file, Path)
        assert type(self.run_date) is date
        assert isinstance(self.ts, datetime)
        assert isinstance(self.window, timedelta)
        assert isinstance(self.env, CliEnv)
        self.output().write_json(
            {
                "run_date": self.run_date.isoformat(),
                "ts_utc": self.ts.astimezone(UTC).isoformat(),
                "window_seconds": self.window.total_seconds(),
                "env": self.env.value,
            }
        )


class NotATask:
    pass


def test_cli_version_flag(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        build_parser().parse_args(["--version"])
    assert exc_info.value.code == 0
    captured = capsys.readouterr()
    assert __version__ in captured.out


def test_cli_parses_raw_params_and_typed_annotations() -> None:
    from gooigi.codec import instantiate_task_from_cli_params

    args = build_parser().parse_args(
        [
            "mod.sub:MyTask",
            "--param",
            "date=2026-01-15",
            "--param",
            "count=42",
            "--param",
            "enabled=true",
            "--resource",
            "db=2",
        ]
    )
    assert args.task == ("mod.sub", "MyTask")
    assert dict(args.param) == {"date": "2026-01-15", "count": "42", "enabled": "true"}
    assert dict(args.resource) == {"db": 2}

    @dataclass(frozen=True)
    class TypedCliParamsTask(Task):
        zip_code: str
        account_id: str
        count: int
        enabled: bool
        tags: list[str]
        meta: dict[str, int]

    inst = instantiate_task_from_cli_params(
        TypedCliParamsTask,
        {
            "zip_code": "01234",
            "account_id": "98765",
            "count": "42",
            "enabled": "true",
            "tags": '["a", "b"]',
            "meta": '{"x": 1}',
        },
    )
    assert isinstance(inst, TypedCliParamsTask)
    assert inst.zip_code == "01234"
    assert inst.account_id == "98765"
    assert inst.count == 42
    assert inst.enabled is True
    assert inst.tags == ["a", "b"]
    assert inst.meta == {"x": 1}


@pytest.mark.parametrize(
    "argv",
    [
        ["missing_colon"],
        ["mod:"],
        [":Cls"],
        ["mod:Cls", "--param", "no_equals"],
        ["mod:Cls", "--param", "=empty_key"],
        ["mod:Cls", "--resource", "db"],
        ["mod:Cls", "--resource", "=2"],
        ["mod:Cls", "--resource", "db=not_an_int"],
        ["mod:Cls", "--resource", "db=-1"],
    ],
)
def test_cli_rejects_malformed_arguments(argv: list[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        build_parser().parse_args(argv)
    assert exc_info.value.code == 2


def test_cli_rejects_non_luigi_task_class() -> None:
    spec = f"{NotATask.__module__}:{NotATask.__name__}"
    with pytest.raises(SystemExit, match="is not a Task subclass"):
        main([spec, "--local"])


def test_cli_local_success_with_resource(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out_file = tmp_path / "cli_ok.txt"
    spec = f"{CliOkTask.__module__}:{CliOkTask.__name__}"
    code = main(
        [
            spec,
            "--local",
            "--param",
            f"out_file={out_file}",
            "--param",
            "count=7",
            "--resource",
            "db=1",
        ]
    )
    assert code == 0
    assert out_file.read_text() == "ok:7"
    captured = capsys.readouterr()
    assert "✓ Gooigi Run · SUCCEEDED" in captured.out
    assert "1 succeeded" in captured.out
    assert "CliOkTask(" in captured.out


def test_cli_local_failure_returns_nonzero(
    capsys: pytest.CaptureFixture[str],
) -> None:
    spec = f"{CliFailTask.__module__}:{CliFailTask.__name__}"
    code = main([spec, "--local", "--param", "reason=cli-boom"])
    assert code == 1
    captured = capsys.readouterr()
    assert "✗ Gooigi Run · FAILED" in captured.out
    assert "1 failed" in captured.out
    assert "cli-boom" in captured.out


def test_cli_local_no_fail_on_error_still_returns_nonzero(
    capsys: pytest.CaptureFixture[str],
) -> None:
    spec = f"{CliFailTask.__module__}:{CliFailTask.__name__}"
    code = main([spec, "--local", "--no-fail-on-error"])
    assert code == 1
    captured = capsys.readouterr()
    assert "✗ Gooigi Run · FAILED" in captured.out
    assert "1 failed" in captured.out


def test_cli_local_coerces_date_datetime_timedelta_enum_and_path(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    out_file = tmp_path / "cli_typed.json"
    spec = f"{CliTypedDateTask.__module__}:{CliTypedDateTask.__name__}"
    code = main(
        [
            spec,
            "--local",
            "--param",
            f"out_file={out_file}",
            "--param",
            "run_date=2026-01-15",
            "--param",
            "ts=2026-01-15T10:30:00Z",
            "--param",
            "window=1800",
            "--param",
            "env=prod",
        ]
    )
    assert code == 0
    assert out_file.exists()
    text = out_file.read_text()
    assert '"run_date": "2026-01-15"' in text
    assert '"ts_utc": "2026-01-15T10:30:00+00:00"' in text
    assert '"window_seconds": 1800.0' in text
    assert '"env": "prod"' in text
    captured = capsys.readouterr()
    assert "✓ Gooigi Run · SUCCEEDED" in captured.out
    assert "1 succeeded" in captured.out


def test_cli_rejects_invalid_typed_parameter(tmp_path: Path) -> None:
    out_file = tmp_path / "bad.json"
    spec = f"{CliTypedDateTask.__module__}:{CliTypedDateTask.__name__}"
    with pytest.raises(SystemExit, match="Invalid parameters"):
        main(
            [
                spec,
                "--local",
                "--param",
                f"out_file={out_file}",
                "--param",
                "run_date=not-a-date",
                "--param",
                "ts=2026-01-15T10:30:00Z",
            ]
        )


def test_cli_worker_and_ui_parsers() -> None:
    w_args = build_worker_parser().parse_args(
        [
            "--task-queue",
            "gpu",
            "--resource",
            "gpu=4",
            "--lease-ttl-seconds",
            "900",
            "--max-concurrent-activities",
            "8",
            "--max-concurrent-workflow-tasks",
            "16",
            "--graceful-shutdown-seconds",
            "30",
            "--allowed-modules",
            "my_company.pipelines",
            "--tls",
            "--api-key",
            "tok",
        ]
    )
    assert w_args.task_queue == "gpu"
    assert dict(w_args.resource) == {"gpu": 4}
    assert w_args.lease_ttl_seconds == 900.0
    assert w_args.max_concurrent_activities == 8
    assert w_args.max_concurrent_workflow_tasks == 16
    assert w_args.graceful_shutdown_seconds == 30.0
    assert w_args.allowed_modules == ["my_company.pipelines"]
    assert w_args.tls is True
    assert w_args.api_key == "tok"

    ui_args = build_ui_parser().parse_args(
        [
            "--read-only",
            "--allowed-modules",
            "my_company.pipelines",
            "--allowed-modules",
            "examples.",
            "--unsafe-allow-all-modules",
            "--tls",
        ]
    )
    assert ui_args.read_only is True
    assert ui_args.allowed_modules == ["my_company.pipelines", "examples."]
    assert ui_args.unsafe_allow_all_modules is True
    assert ui_args.tls is True

    run_args = build_parser().parse_args(
        ["mod:Task", "--tls", "--api-key", "abc", "--namespace", "prod"]
    )
    assert run_args.tls is True
    assert run_args.api_key == "abc"
    assert run_args.namespace == "prod"


def test_cli_root_help_and_ui_host_guards(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(["--help"])
    assert exc_info.value.code == 0
    out = capsys.readouterr().out
    assert "worker" in out
    assert "ui" in out
    assert "run" in out

    ui_args = build_ui_parser().parse_args(
        ["--allowed-hosts", "gooigi.internal", "--allowed-hosts", "localhost"]
    )
    assert ui_args.allowed_hosts == ["gooigi.internal", "localhost"]

    run_args = build_parser().parse_args(
        [
            "mod:Task",
            "--local",
            "--ui",
            "--ui-read-only",
            "--ui-allowed-modules",
            "pkg.a",
            "--ui-allowed-hosts",
            "localhost",
        ]
    )
    assert run_args.ui_read_only is True
    assert run_args.ui_allowed_modules == ["pkg.a"]
    assert run_args.ui_allowed_hosts == ["localhost"]


async def test_cli_attaches_to_existing_resource_manager_without_resource_flag() -> (
    None
):
    from unittest.mock import AsyncMock, MagicMock, patch

    from gooigi import ExecutionSummary
    from gooigi.cli import _run_cli

    spec = f"{CliOkTask.__module__}:{CliOkTask.__name__}"
    args = build_parser().parse_args(
        [
            spec,
            "--param",
            "out_file=/tmp/unused.txt",
            "--resource-manager-id",
            "prod-rm",
        ]
    )
    assert args.resource == []
    assert args.resource_manager_id == "prod-rm"

    fake_client = MagicMock()
    fake_summary = ExecutionSummary(root_task_id="root", outcomes={})
    ensure_mock = AsyncMock()
    run_mock = AsyncMock(return_value=fake_summary)

    with (
        patch("gooigi.cli.connect_client", AsyncMock(return_value=fake_client)),
        patch("gooigi.cli.ensure_resource_manager", ensure_mock),
        patch("gooigi.cli.run_task", run_mock),
    ):
        result = await _run_cli(args)

    assert result is fake_summary
    ensure_mock.assert_not_awaited()
    run_mock.assert_awaited_once()
    assert run_mock.await_args is not None
    assert run_mock.await_args.kwargs["options"].resource_manager_id == "prod-rm"


async def test_cli_worker_registers_sigterm_handler_and_calls_shutdown() -> None:
    import asyncio
    import signal
    from unittest.mock import AsyncMock, MagicMock, patch

    from gooigi.cli import _run_worker_cli

    args = build_worker_parser().parse_args(["--task-queue", "gpu"])
    fake_client = MagicMock()
    fake_client.namespace = "default"

    shutdown_called = asyncio.Event()
    registered_handlers: dict[int, object] = {}

    class _FakeWorker:
        async def run(self) -> None:
            # Simulate receiving SIGTERM while worker is running.
            handler = registered_handlers.get(signal.SIGTERM)
            assert callable(handler)
            handler()
            await shutdown_called.wait()

        async def shutdown(self) -> None:
            shutdown_called.set()

    loop = asyncio.get_running_loop()
    orig_add = loop.add_signal_handler
    orig_remove = loop.remove_signal_handler

    def _fake_add(sig: int, callback: object, *cb_args: object) -> None:
        registered_handlers[sig] = callback

    def _fake_remove(sig: int) -> bool:
        return registered_handlers.pop(sig, None) is not None

    with (
        patch("gooigi.cli.connect_client", AsyncMock(return_value=fake_client)),
        patch("gooigi.cli.create_worker", return_value=_FakeWorker()),
        patch.object(loop, "add_signal_handler", side_effect=_fake_add),
        patch.object(loop, "remove_signal_handler", side_effect=_fake_remove),
    ):
        await _run_worker_cli(args)

    assert shutdown_called.is_set()
    assert signal.SIGTERM not in registered_handlers
    assert orig_add is not None
    assert orig_remove is not None


def test_cli_parser_supports_deduplicate_max_attempts_and_timeout_seconds() -> None:
    parser = build_parser()
    args = parser.parse_args(
        [
            "examples.hockey_stats:PublishNightlyReport",
            "--deduplicate",
            "--max-attempts",
            "3",
            "--timeout-seconds",
            "600",
        ]
    )
    assert args.deduplicate is True
    assert args.max_attempts == 3
    assert args.timeout_seconds == 600


@dataclass(frozen=True)
class BackfillPartitionTask(Task):
    run_date: date
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/bf_{self.run_date.isoformat()}.txt")

    def run(self) -> None:
        self.output().write_text(self.run_date.isoformat())


@dataclass(frozen=True)
class FailingBackfillPartitionTask(Task):
    run_date: date

    def run(self) -> None:
        if self.run_date == date(2026, 1, 2):
            raise RuntimeError("boom-on-day-2")


def test_cli_parsers_expose_schedule_and_backfill() -> None:
    root_help = build_root_parser().format_help()
    assert "schedule" in root_help
    assert "backfill" in root_help

    sched_args = build_schedule_parser().parse_args(
        [
            "my_mod:MyTask",
            "--schedule-id",
            "daily-1",
            "--cron",
            "0 6 * * *",
            "--logical-date-param",
            "date",
            "--overlap-policy",
            "BUFFER_ONE",
            "--paused",
        ]
    )
    assert sched_args.schedule_id == "daily-1"
    assert sched_args.cron == ["0 6 * * *"]
    assert sched_args.logical_date_param == "date"
    assert sched_args.overlap_policy == "BUFFER_ONE"
    assert sched_args.paused is True

    bf_args = build_backfill_parser().parse_args(
        [
            "my_mod:MyTask",
            "--date-param",
            "run_date",
            "--start",
            "2026-01-01",
            "--end",
            "2026-01-03",
            "--max-concurrency",
            "2",
            "--local",
        ]
    )
    assert bf_args.start == date(2026, 1, 1)
    assert bf_args.end == date(2026, 1, 3)
    assert bf_args.max_concurrency == 2
    assert bf_args.local is True


def test_cli_schedule_and_backfill_argument_validation() -> None:
    with pytest.raises(SystemExit) as exc1:
        main(["schedule", "my_mod:MyTask", "--schedule-id", "s1"])
    assert exc1.value.code == 2

    with pytest.raises(SystemExit) as exc2:
        main(
            [
                "backfill",
                "my_mod:MyTask",
                "--date-param",
                "date",
                "--start",
                "2026-01-10",
                "--end",
                "2026-01-05",
            ]
        )
    assert exc2.value.code == 2


def test_cli_backfill_local_runs_date_range(tmp_path: Path) -> None:
    code = main(
        [
            "backfill",
            f"{BackfillPartitionTask.__module__}:{BackfillPartitionTask.__name__}",
            "--local",
            "--date-param",
            "run_date",
            "--start",
            "2026-01-01",
            "--end",
            "2026-01-03",
            "--max-concurrency",
            "2",
            "--param",
            f"work_dir={tmp_path}",
        ]
    )
    assert code == 0
    for day in ("2026-01-01", "2026-01-02", "2026-01-03"):
        assert (tmp_path / f"bf_{day}.txt").read_text() == day


def test_worker_parser_log_level_and_prometheus_address() -> None:
    args = build_worker_parser().parse_args(
        ["--log-level", "info", "--prometheus-address", "0.0.0.0:9090"]
    )
    assert args.log_level == "INFO"
    assert args.prometheus_address == "0.0.0.0:9090"


def test_cli_missing_task_class_returns_exit_code_1(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = main([f"{CliOkTask.__module__}:DefinitelyMissingTask"])
    assert code == 1
    err = capsys.readouterr().err
    assert "DefinitelyMissingTask" in err


def test_cli_backfill_failure_prints_display_name_and_error(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = main(
        [
            "backfill",
            f"{FailingBackfillPartitionTask.__module__}:{FailingBackfillPartitionTask.__name__}",
            "--local",
            "--date-param",
            "run_date",
            "--start",
            "2026-01-01",
            "--end",
            "2026-01-02",
            "--max-concurrency",
            "2",
        ]
    )
    assert code == 1
    out = capsys.readouterr().out
    assert "FailingBackfillPartitionTask(run_date=2026-01-02)" in out
    assert "boom-on-day-2" in out


def test_cli_worker_and_ui_ops_flags() -> None:
    w_args = build_worker_parser().parse_args(
        [
            "--log-format",
            "json",
            "--health-address",
            "127.0.0.1:8085",
            "--data-converter",
            "my_pkg.codec:converter",
            "--no-cwd-import",
        ]
    )
    assert w_args.log_format == "json"
    assert w_args.health_address == "127.0.0.1:8085"
    assert w_args.data_converter == "my_pkg.codec:converter"
    assert w_args.no_cwd_import is True

    ui_args = build_ui_parser().parse_args(
        [
            "--data-converter",
            "my_pkg.codec:make_converter",
            "--no-cwd-import",
        ]
    )
    assert ui_args.data_converter == "my_pkg.codec:make_converter"
    assert ui_args.no_cwd_import is True


def test_json_log_formatter_emits_single_line_json() -> None:
    import json
    import logging

    from gooigi.cli import _JsonLogFormatter

    formatter = _JsonLogFormatter()
    record = logging.LogRecord(
        name="gooigi.worker",
        level=logging.INFO,
        pathname=__file__,
        lineno=42,
        msg="worker ready on %s",
        args=("gpu",),
        exc_info=None,
    )
    line = formatter.format(record)
    assert "\n" not in line
    payload = json.loads(line)
    assert payload["level"] == "INFO"
    assert payload["logger"] == "gooigi.worker"
    assert payload["message"] == "worker ready on gpu"
    assert "timestamp" in payload


_TEST_CONVERTER_INSTANCE = None


def _make_test_converter() -> object:
    from temporalio.converter import DataConverter

    return DataConverter.default


def _make_bad_converter() -> object:
    return "not-a-converter"


async def test_load_data_converter_instance_factory_and_env_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from unittest.mock import AsyncMock, patch

    from temporalio.converter import DataConverter

    from gooigi import connect_client
    from gooigi.worker import load_data_converter

    global _TEST_CONVERTER_INSTANCE
    _TEST_CONVERTER_INSTANCE = DataConverter.default

    inst_spec = f"{__name__}:_TEST_CONVERTER_INSTANCE"
    factory_spec = f"{__name__}:_make_test_converter"
    bad_spec = f"{__name__}:_make_bad_converter"

    assert load_data_converter(inst_spec) is DataConverter.default
    assert load_data_converter(factory_spec) is DataConverter.default

    with pytest.raises(ValueError, match=r"module\.path:attr"):
        load_data_converter("missing_colon")
    with pytest.raises(TypeError, match="DataConverter"):
        load_data_converter(bad_spec)

    monkeypatch.setenv("GOOIGI_DATA_CONVERTER", factory_spec)
    with patch("gooigi.worker.Client.connect", new_callable=AsyncMock) as mock_connect:
        await connect_client("localhost:7233")
        assert mock_connect.await_args is not None
        assert mock_connect.await_args.kwargs["data_converter"] is DataConverter.default


async def test_running_worker_health_server_healthz_readyz_and_draining() -> None:
    from unittest.mock import AsyncMock, MagicMock

    import httpx

    from gooigi.worker import running_worker_health_server

    healthy = True
    ready = True

    async def _check_health() -> bool:
        return healthy

    fake_client = MagicMock()
    fake_client.service_client = MagicMock()
    fake_client.service_client.check_health = AsyncMock(side_effect=_check_health)

    async with (
        running_worker_health_server(
            fake_client,
            host="127.0.0.1",
            port=0,
            is_ready=lambda: ready,
        ) as (bound_host, bound_port),
        httpx.AsyncClient(base_url=f"http://{bound_host}:{bound_port}") as http,
    ):
        r_health = await http.get("/healthz")
        assert r_health.status_code == 200
        assert r_health.json()["status"] == "ok"

        r_ready = await http.get("/readyz")
        assert r_ready.status_code == 200
        assert r_ready.json()["status"] == "ready"

        # Temporal health check failing -> /readyz returns 503, /healthz still 200
        healthy = False
        assert (await http.get("/healthz")).status_code == 200
        r_unhealthy = await http.get("/readyz")
        assert r_unhealthy.status_code == 503
        assert r_unhealthy.json()["reason"] == "temporal_unhealthy"

        # Draining / shutting down -> /readyz returns 503
        healthy = True
        ready = False
        r_drain = await http.get("/readyz")
        assert r_drain.status_code == 503
        assert r_drain.json()["reason"] == "shutting_down"

        # Unknown path -> 404
        assert (await http.get("/unknown")).status_code == 404
