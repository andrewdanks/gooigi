"""Minimal two-task Gooigi pipeline for the README quickstart.

Run locally with an ephemeral Temporal server and Web UI::

    gooigi examples.simple:DailyReport --local --ui --param date=2026-01-15
"""

from __future__ import annotations

from dataclasses import dataclass
import datetime

import gooigi


@dataclass(frozen=True)
class FetchMetrics(gooigi.Task):
    date: datetime.date

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"/tmp/gooigi-demo/metrics_{self.date}.json")

    def run(self) -> None:
        self.output().write_json({"date": str(self.date), "visits": 42})


@dataclass(frozen=True)
class DailyReport(gooigi.Task):
    date: datetime.date

    def requires(self) -> gooigi.Task:
        return FetchMetrics(date=self.date)

    def output(self) -> gooigi.LocalTarget:
        return gooigi.LocalTarget(f"/tmp/gooigi-demo/report_{self.date}.txt")

    def run(self) -> None:
        metrics = self.input().read_json()
        self.output().write_text(f"{metrics['date']}: {metrics['visits']} visits\n")
