"""Collection runs and the reprocessing flow.

``Collector`` fetches and validates one key at a time. Each outcome is recorded in the
manifest:

* ``ok``       raw payload and rows are stored, the key is exported.
* ``corrupt``  the payload failed validation or a checksum; it is quarantined.
* ``missing``  the API returned no data for the key.
* ``failed``   a transient failure that retries did not clear, or a permanent one.

``ReprocessFlow`` runs over the keys that are not ``ok`` yet, dataset by dataset in
dependency order, and stops retrying a key after ``max_attempts``. Keys that reach the
limit are listed under ``needs_review`` so a person can decide what to do with them.
"""

from __future__ import annotations

import logging
from collections import Counter
from typing import Sequence

from .datasets import Dataset, export_map
from .errors import (
    AccessError,
    CorruptPayloadError,
    MissingDataError,
    PermanentError,
    TransientError,
)
from .store import Workspace

log = logging.getLogger("collection")


class Collector:
    def __init__(self, workspace: Workspace, max_attempts: int) -> None:
        self.workspace = workspace
        self.max_attempts = max_attempts

    def collect(self, dataset: Dataset, keys: Sequence[str]) -> dict[str, int]:
        """Collect each key and return a count of outcomes. Saves the manifest at the end."""
        outcomes: Counter[str] = Counter()
        try:
            for key in keys:
                outcomes[self._collect_key(dataset, key)] += 1
        finally:
            self.workspace.save_manifest()
        log.info("%s: %s", dataset.name, dict(outcomes) or "nothing to collect")
        return dict(outcomes)

    def collect_pending(self, datasets: Sequence[Dataset], only: str = "all") -> dict[str, dict]:
        """Collect every key that is not ``ok`` yet, dataset by dataset in the given order.

        ``only`` limits the run to one dataset name. Keys already ``ok`` are never fetched again.
        """
        report: dict[str, dict] = {}
        for dataset in datasets:
            if only not in ("all", dataset.name):
                continue
            pending = [key for key in dataset.keys(self.workspace)
                       if (self.workspace.entry(dataset.name, key) or {}).get("status") != "ok"]
            report[dataset.name] = {"attempted": len(pending),
                                    "outcomes": self.collect(dataset, pending)}
        return report

    def _collect_key(self, dataset: Dataset, key: str) -> str:
        previous = self.workspace.entry(dataset.name, key)
        attempts = (previous or {}).get("attempts", 0) + 1
        raw: dict | None = None
        try:
            raw = dataset.fetch(key)
            tables = dataset.rows(key, raw)
        except AccessError:
            raise  # a bad key stops the whole run; recording it per key would hide the cause
        except CorruptPayloadError as exc:
            return self._fail(dataset, key, "corrupt", attempts, exc, payload=exc.payload)
        except MissingDataError as exc:
            return self._fail(dataset, key, "missing", attempts, exc)
        except (TransientError, PermanentError) as exc:
            return self._fail(dataset, key, "failed", attempts, exc)

        sha = self.workspace.save_raw(dataset.name, key, raw)
        self.workspace.save_rows(dataset.name, key, tables)
        self.workspace.record(dataset.name, key, status="ok", attempts=attempts, sha256=sha)
        return "ok"

    def _fail(self, dataset: Dataset, key: str, status: str, attempts: int, exc: Exception,
              payload: object = None) -> str:
        reason = f"{type(exc).__name__}: {exc}"
        if payload is not None:
            self.workspace.quarantine(dataset.name, key, payload, reason)
        # A key that failed must not keep rows from an earlier successful run.
        self.workspace.discard(dataset.name, key, reason)
        self.workspace.record(dataset.name, key, status=status, attempts=attempts, error=reason)
        log.warning("%s %s: %s (%s)", dataset.name, key, status, reason)
        return status


class ReprocessFlow:
    """Re-collect every key that is not ``ok`` and still has attempts left."""

    def __init__(self, workspace: Workspace, datasets: Sequence[Dataset], max_attempts: int) -> None:
        self.workspace = workspace
        self.datasets = list(datasets)
        self.max_attempts = max_attempts
        self.collector = Collector(workspace, max_attempts)

    def run(self, export: bool = True) -> dict:
        """Retry what is not ok. With ``export=False`` the silver tables are left to a later stage."""
        self._mark_integrity_failures()
        report: dict[str, dict] = {}
        for dataset in self.datasets:
            pending = [key for key in dataset.keys(self.workspace) if self._needs_retry(dataset.name, key)]
            outcome = self.collector.collect(dataset, pending)
            report[dataset.name] = {"attempted": len(pending), "outcomes": outcome}
        result = {"datasets": report, "needs_review": self.needs_review()}
        if export:
            result["exported_rows"] = self.workspace.export(export_map(self.datasets))
        return result

    def needs_review(self) -> list[dict]:
        return [
            {"dataset": e["dataset"], "key": e["key"], "status": e["status"],
             "attempts": e["attempts"], "last_error": e["last_error"]}
            for e in self.workspace.entries()
            if e["status"] != "ok" and e["attempts"] >= self.max_attempts
        ]

    def _needs_retry(self, dataset: str, key: str) -> bool:
        entry = self.workspace.entry(dataset, key)
        if entry is None:
            return True  # never attempted: a missing key is a gap to fill
        return entry["status"] != "ok" and entry["attempts"] < self.max_attempts

    def _mark_integrity_failures(self) -> None:
        """Mark ok keys whose stored raw file is gone or changed, so they are reprocessed."""
        for dataset, key, reason in self.workspace.verify():
            self.workspace.discard(dataset, key, reason)
            previous = self.workspace.entry(dataset, key) or {}
            self.workspace.record(dataset, key, status="corrupt",
                                  attempts=previous.get("attempts", 0), error=reason)
            log.warning("%s %s: %s", dataset, key, reason)
        self.workspace.save_manifest()
