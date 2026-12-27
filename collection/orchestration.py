"""Orchestration: the order of the stages, the quality gate between them, and the schedule.

The pipeline runs four stages in order::

    collect       fetch every key that is not ok yet                         (API -> bronze)
    reprocess     retry corrupt, missing and failed keys within the budget   (API -> bronze)
    quality_gate  stop here if too many keys are still not ok
    publish       rebuild the typed parquet tables from validated rows       (bronze -> silver files)

The gate is what protects the layers after this one: a run that leaves a dataset below its
required completeness publishes nothing, and the report says which dataset failed.

The schedule is declared here and is **off by default**. Whatever trigger you configure in
Fabric (or elsewhere) should call ``python -m collection run --scheduled``. While
``Schedule.enabled`` is false that call does nothing and exits 0, so a trigger left
configured in the workspace costs nothing. Turn it on with ``TFL_SCHEDULE_ENABLED=true``.
"""

from __future__ import annotations

import functools
import logging
import os
import time
from dataclasses import dataclass, field
from typing import Callable, Mapping, Sequence

from .collector import Collector, ReprocessFlow
from .datasets import Dataset, export_map
from .store import Workspace

log = logging.getLogger("collection")

TRUE_VALUES = {"1", "true", "yes", "on"}


@dataclass(frozen=True)
class Schedule:
    """When the pipeline should run. Declared in code, disabled until switched on."""

    cron: str = "0 5 * * 1"          # Mondays at 05:00
    timezone: str = "Europe/London"
    enabled: bool = False

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "Schedule":
        env = os.environ if environ is None else environ
        return cls(
            cron=env.get("TFL_SCHEDULE_CRON", cls.cron),
            enabled=env.get("TFL_SCHEDULE_ENABLED", "").strip().lower() in TRUE_VALUES,
        )

    def describe(self) -> dict:
        return {"cron": self.cron, "timezone": self.timezone, "enabled": self.enabled}


@dataclass(frozen=True)
class GateResult:
    passed: bool
    datasets: list[dict]

    def as_dict(self) -> dict:
        return {"passed": self.passed, "datasets": self.datasets}


@dataclass(frozen=True)
class QualityGate:
    """The share of a dataset's keys that may be not ok before the run stops.

    The defaults require stops, lines and route sequences to be complete. Timetables may miss
    up to 35%: TfL answers HTTP 404 for stop pairs it publishes no timetable for (about a
    quarter of the pairs, mostly rail-only stops), and those are gaps, not failures.
    """

    max_not_ok: Mapping[str, float] = field(default_factory=lambda: {
        "stop_points": 0.0,
        "lines": 0.0,
        "route_sequences": 0.0,
        "timetables": 0.35,
    })

    def evaluate(self, workspace: Workspace, datasets: Sequence[Dataset]) -> GateResult:
        results = []
        for dataset in datasets:
            keys = dataset.keys(workspace)
            ok = sum(1 for key in keys if (workspace.entry(dataset.name, key) or {}).get("status") == "ok")
            allowed = self.max_not_ok.get(dataset.name, 0.0)
            not_ok_share = (len(keys) - ok) / len(keys) if keys else 1.0  # no keys means no upstream data
            results.append({
                "dataset": dataset.name,
                "keys": len(keys),
                "ok": ok,
                "not_ok_share": round(not_ok_share, 4),
                "allowed": allowed,
                "passed": bool(keys) and not_ok_share <= allowed,
            })
        return GateResult(passed=all(r["passed"] for r in results), datasets=results)


def stage(name: str, order: int) -> Callable:
    """Mark a ``TflPipeline`` method as a stage. Stages run by ascending ``order``."""

    def decorate(fn: Callable) -> Callable:
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            started = time.monotonic()
            log.info("stage %s: start", name)
            result = fn(*args, **kwargs)
            log.info("stage %s: done in %.1fs", name, time.monotonic() - started)
            return result

        wrapper._stage = (order, name)  # type: ignore[attr-defined]
        return wrapper

    return decorate


class TflPipeline:
    """Runs the collection stages in order and stops at a failed gate."""

    def __init__(self, workspace: Workspace, datasets: Sequence[Dataset], max_attempts: int,
                 schedule: Schedule | None = None, gate: QualityGate | None = None) -> None:
        self.workspace = workspace
        self.datasets = list(datasets)
        self.max_attempts = max_attempts
        self.schedule = schedule or Schedule()
        self.gate = gate or QualityGate()

    # --- stages ----------------------------------------------------------------------

    @stage("collect", 1)
    def collect(self) -> dict:
        return Collector(self.workspace, self.max_attempts).collect_pending(self.datasets)

    @stage("reprocess", 2)
    def reprocess(self) -> dict:
        return ReprocessFlow(self.workspace, self.datasets, self.max_attempts).run(export=False)

    @stage("quality_gate", 3)
    def quality_gate(self) -> dict:
        return self.gate.evaluate(self.workspace, self.datasets).as_dict()

    @stage("publish", 4)
    def publish(self) -> dict:
        return {"exported_rows": self.workspace.export(export_map(self.datasets))}

    # --- running ---------------------------------------------------------------------

    def stages(self) -> list[tuple[str, Callable[[], dict]]]:
        found = []
        for attribute in dir(self):
            member = getattr(self, attribute)
            if callable(member) and hasattr(member, "_stage"):
                order, name = member._stage
                found.append((order, name, member))
        return [(name, member) for _, name, member in sorted(found, key=lambda item: item[0])]

    def run(self, scheduled: bool = False) -> dict:
        """Run every stage. ``scheduled=True`` is what a trigger passes; it honours the schedule switch."""
        if scheduled and not self.schedule.enabled:
            log.info("schedule is disabled; nothing to do")
            return {"status": "skipped", "reason": "schedule disabled", "schedule": self.schedule.describe()}

        report: dict = {"status": "ok", "stages": {}}
        for name, action in self.stages():
            result = action()
            report["stages"][name] = result
            if result.get("passed") is False:
                report["status"] = "gate_failed"
                break
        report["needs_review"] = [
            {"dataset": e["dataset"], "key": e["key"], "status": e["status"],
             "attempts": e["attempts"], "last_error": e["last_error"]}
            for e in self.workspace.entries()
            if e["status"] != "ok" and e["attempts"] >= self.max_attempts
        ]
        return report
