"""Tests for the `temporal-luigi` CLI runner."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from pathlib import Path

import pytest

from temporal_luigi import LocalTarget, LuigiTask, TaskConfig, __version__
from temporal_luigi.cli import build_parser, main


@dataclass(frozen=True)
class CliOkTask(LuigiTask):
    out_file: str
    count: int = 1
    config = TaskConfig(resources={"db": 1})

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def run(self) -> None:
        self.output().write_text(f"ok:{self.count}")


@dataclass(frozen=True)
class CliFailTask(LuigiTask):
    reason: str = "boom"

    def run(self) -> None:
        raise RuntimeError(self.reason)


class CliEnv(StrEnum):
    DEV = "dev"
    PROD = "prod"


@dataclass(frozen=True)
class CliTypedDateTask(LuigiTask):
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


class NotALuigiTask:
    pass


def test_cli_version_flag(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        build_parser().parse_args(["--version"])
    assert exc_info.value.code == 0
    captured = capsys.readouterr()
    assert __version__ in captured.out


def test_cli_parses_json_and_string_params() -> None:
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
    assert dict(args.param) == {"date": "2026-01-15", "count": 42, "enabled": True}
    assert dict(args.resource) == {"db": 2}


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
    spec = f"{NotALuigiTask.__module__}:{NotALuigiTask.__name__}"
    with pytest.raises(SystemExit, match="is not a LuigiTask subclass"):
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
    assert "===== Luigi Execution Summary =====" in captured.out
    assert "1 SUCCEEDED" in captured.out


def test_cli_local_failure_returns_nonzero(
    capsys: pytest.CaptureFixture[str],
) -> None:
    spec = f"{CliFailTask.__module__}:{CliFailTask.__name__}"
    code = main([spec, "--local", "--param", "reason=cli-boom"])
    assert code == 1
    captured = capsys.readouterr()
    assert "1 FAILED" in captured.out
    assert "cli-boom" in captured.out


def test_cli_local_no_fail_on_error_still_returns_nonzero(
    capsys: pytest.CaptureFixture[str],
) -> None:
    spec = f"{CliFailTask.__module__}:{CliFailTask.__name__}"
    code = main([spec, "--local", "--no-fail-on-error"])
    assert code == 1
    captured = capsys.readouterr()
    assert "1 FAILED" in captured.out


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
            "window=PT30M",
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
    assert "1 SUCCEEDED" in captured.out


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
