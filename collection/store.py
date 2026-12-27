"""Bronze and silver storage for collected data.

Two roots, mirroring the Lakehouse layout (``Files/raw/<source>/`` for bronze, ``Files/<area>/``
for the parquet inputs the notebooks read)::

    bronze_dir/                          e.g. Files/raw/tfl_api
        <dataset>/<key>.json             payload exactly as received, after validation (checksummed)
        _quarantine/<dataset>/...        payloads that failed validation or a checksum check
        manifest.json                    one entry per dataset key: status, attempts, checksum
        last_run.json                    report of the latest run

    silver_dir/                          e.g. Files/tfl_api
        <table>.parquet                  validated, cleaned tables (typed), rebuilt on every export
        csv/<table>.csv                  the same tables for inspection
        _rows/<dataset>/<key>.json       validated rows per key (the source the tables are rebuilt from)

Only ``status == "ok"`` keys reach silver. A key that fails is removed from silver and its
bronze file is quarantined, so a failed reprocess never leaves stale or partial rows behind.
Bronze files are never edited after they are written.
"""

from __future__ import annotations

import csv
import hashlib
import json
import re
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Mapping

STATUSES = ("ok", "corrupt", "missing", "failed")


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _replace(tmp: Path, target: Path, attempts: int = 8) -> None:
    """Atomically replace ``target`` with ``tmp``.

    On Windows the replace can fail with PermissionError while a scanner or indexer briefly holds
    the target open, so it is retried a few times before the error is raised.
    """
    for attempt in range(1, attempts + 1):
        try:
            tmp.replace(target)
            return
        except PermissionError:
            if attempt == attempts:
                raise
            time.sleep(0.05 * attempt)


def safe_name(key: str) -> str:
    """A filesystem-safe name for a key. Keys that needed changing get a short hash suffix."""
    cleaned = re.sub(r"[^A-Za-z0-9_.-]", "_", key)
    if cleaned == key:
        return cleaned
    digest = hashlib.sha1(key.encode("utf-8")).hexdigest()[:8]
    return f"{cleaned}-{digest}"


@dataclass(frozen=True)
class TableSpec:
    """How one silver table is built and typed.

    ``dtypes`` names the non-text columns: ``float``, ``bool`` or ``list`` (of text). Every
    other column is text. ``unique`` names a column whose first value wins across keys.
    """

    dataset: str
    columns: tuple[str, ...]
    unique: str | None = None
    dtypes: Mapping[str, str] = field(default_factory=dict)


class Workspace:
    def __init__(self, bronze_dir: Path, silver_dir: Path) -> None:
        self.bronze_dir = Path(bronze_dir)
        self.silver_dir = Path(silver_dir)
        self.manifest_path = self.bronze_dir / "manifest.json"
        self._manifest: dict[str, dict] = {}
        if self.manifest_path.exists():
            self._manifest = json.loads(self.manifest_path.read_text(encoding="utf-8"))

    # --- manifest --------------------------------------------------------------------

    @staticmethod
    def _entry_id(dataset: str, key: str) -> str:
        return f"{dataset}/{key}"

    def entry(self, dataset: str, key: str) -> dict | None:
        return self._manifest.get(self._entry_id(dataset, key))

    def entries(self) -> Iterable[dict]:
        return self._manifest.values()

    def record(self, dataset: str, key: str, *, status: str, attempts: int,
               error: str | None = None, sha256: str | None = None) -> None:
        if status not in STATUSES:
            raise ValueError(f"unknown status {status!r}")
        self._manifest[self._entry_id(dataset, key)] = {
            "dataset": dataset,
            "key": key,
            "status": status,
            "attempts": attempts,
            "last_error": error,
            "sha256": sha256,
            "updated_at": _utc_now(),
        }

    def save_manifest(self) -> None:
        self.bronze_dir.mkdir(parents=True, exist_ok=True)
        tmp = self.manifest_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(self._manifest, indent=1, sort_keys=True), encoding="utf-8")
        _replace(tmp, self.manifest_path)

    def status_counts(self) -> dict[str, dict[str, int]]:
        counts: dict[str, dict[str, int]] = {}
        for entry in self._manifest.values():
            per = counts.setdefault(entry["dataset"], {})
            per[entry["status"]] = per.get(entry["status"], 0) + 1
        return counts

    def save_report(self, report: Mapping) -> None:
        self.bronze_dir.mkdir(parents=True, exist_ok=True)
        (self.bronze_dir / "last_run.json").write_text(
            json.dumps(report, indent=2, default=str), encoding="utf-8")

    # --- bronze, silver rows and quarantine ------------------------------------------

    def _raw_path(self, dataset: str, key: str) -> Path:
        return self.bronze_dir / dataset / f"{safe_name(key)}.json"

    def _rows_path(self, dataset: str, key: str) -> Path:
        return self.silver_dir / "_rows" / dataset / f"{safe_name(key)}.json"

    def save_raw(self, dataset: str, key: str, payload: Mapping) -> str:
        """Write a validated payload to bronze and return its SHA-256 checksum."""
        data = json.dumps(payload, sort_keys=True, indent=1, ensure_ascii=False).encode("utf-8")
        path = self._raw_path(dataset, key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
        return hashlib.sha256(data).hexdigest()

    def save_rows(self, dataset: str, key: str, tables: Mapping[str, list[dict]]) -> None:
        path = self._rows_path(dataset, key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"key": key, "tables": tables}, indent=1, ensure_ascii=False),
                        encoding="utf-8")

    def quarantine(self, dataset: str, key: str, payload: object, reason: str) -> Path:
        """Keep a payload that failed, for inspection. Nothing reads it back automatically."""
        stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        path = self.bronze_dir / "_quarantine" / dataset / f"{safe_name(key)}.{stamp}.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        body = payload if isinstance(payload, (dict, list)) else {"text": str(payload)}
        path.write_text(json.dumps({"reason": reason, "payload": body}, indent=1, default=str,
                                   ensure_ascii=False), encoding="utf-8")
        return path

    def discard(self, dataset: str, key: str, reason: str) -> None:
        """Remove a key's silver rows and move its bronze file to quarantine."""
        rows = self._rows_path(dataset, key)
        if rows.exists():
            rows.unlink()
        raw = self._raw_path(dataset, key)
        if raw.exists():
            try:
                payload = json.loads(raw.read_text(encoding="utf-8"))
            except (json.JSONDecodeError, UnicodeDecodeError):
                payload = raw.read_text(encoding="utf-8", errors="replace")
            self.quarantine(dataset, key, payload, reason)
            raw.unlink()

    def rows(self, dataset: str) -> dict[str, list[dict]]:
        """All silver rows of a dataset, grouped by table, in a stable order."""
        combined: dict[str, list[dict]] = {}
        folder = self.silver_dir / "_rows" / dataset
        if not folder.exists():
            return combined
        for path in sorted(folder.glob("*.json")):
            document = json.loads(path.read_text(encoding="utf-8"))
            for table, rows in document["tables"].items():
                combined.setdefault(table, []).extend(rows)
        return combined

    # --- integrity and export --------------------------------------------------------

    def verify(self) -> list[tuple[str, str, str]]:
        """Check every ``ok`` entry against its bronze file. Returns (dataset, key, reason) problems."""
        problems = []
        for entry in list(self._manifest.values()):
            if entry["status"] != "ok":
                continue
            path = self._raw_path(entry["dataset"], entry["key"])
            if not path.exists():
                problems.append((entry["dataset"], entry["key"], "bronze file is missing"))
                continue
            if hashlib.sha256(path.read_bytes()).hexdigest() != entry["sha256"]:
                problems.append((entry["dataset"], entry["key"], "checksum mismatch"))
        return problems

    def export(self, tables: Mapping[str, TableSpec], *, parquet: bool = True) -> dict[str, int]:
        """Rebuild every silver table from the per-key rows. Returns row counts per table."""
        written: dict[str, int] = {}
        by_dataset: dict[str, dict[str, list[dict]]] = {}
        for table, spec in tables.items():
            if spec.dataset not in by_dataset:
                by_dataset[spec.dataset] = self.rows(spec.dataset)
            rows = by_dataset[spec.dataset].get(table, [])
            if spec.unique:
                rows = _first_per(rows, spec.unique)
            self._write_csv(table, spec, rows)
            if parquet:
                self._write_parquet(table, spec, rows)
            written[table] = len(rows)
        return written

    def _write_csv(self, table: str, spec: TableSpec, rows: list[dict]) -> None:
        folder = self.silver_dir / "csv"
        folder.mkdir(parents=True, exist_ok=True)
        with (folder / f"{table}.csv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(spec.columns), extrasaction="ignore")
            writer.writeheader()
            for row in rows:
                writer.writerow({k: _csv_value(v) for k, v in row.items()})

    def _write_parquet(self, table: str, spec: TableSpec, rows: list[dict]) -> None:
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ImportError as exc:  # pragma: no cover - exercised only without pyarrow
            raise RuntimeError("pyarrow is required to write parquet tables") from exc

        kinds = {"float": pa.float64(), "bool": pa.bool_(), "list": pa.list_(pa.string())}
        schema = pa.schema([(c, kinds.get(spec.dtypes.get(c, ""), pa.string())) for c in spec.columns])
        data = pa.Table.from_pylist([{c: row.get(c) for c in spec.columns} for row in rows],
                                    schema=schema)
        self.silver_dir.mkdir(parents=True, exist_ok=True)
        path = self.silver_dir / f"{table}.parquet"
        tmp = path.with_suffix(".parquet.tmp")
        pq.write_table(data, tmp)
        _replace(tmp, path)


def _first_per(rows: list[dict], column: str) -> list[dict]:
    seen: set = set()
    kept = []
    for row in rows:
        if row[column] not in seen:
            seen.add(row[column])
            kept.append(row)
    return kept


def _csv_value(value: object) -> object:
    if isinstance(value, list):
        return "|".join(str(item) for item in value)
    if value is None:
        return ""
    return value
