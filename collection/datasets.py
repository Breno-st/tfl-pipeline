"""Datasets: what to collect, how to fetch it, and how to turn a payload into clean rows.

Each dataset depends on the ones before it, in this order:

    stop_points                    (keys: configured stop types)
    lines                          (keys: configured transport modes)
    route_sequences                (keys: line ids from ``lines``)
    timetables                     (keys: consecutive stop pairs from ``route_sequences``)

A dataset's ``keys`` reads the silver rows of its upstream dataset, so a re-run after a
failure picks up exactly the keys that are still missing.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from typing import Iterable

from .decorators import non_empty, validated
from .endpoints import Endpoints
from .models import (
    INTERVAL_IDS,
    LinesPayload,
    RouteSequence,
    StopPointPage,
    Timetable,
)
from .settings import Settings
from .store import TableSpec, Workspace

PAIR_SEPARATOR = "|"


class Dataset(ABC):
    """One collected dataset. Subclasses set ``name`` and ``tables`` and implement three hooks."""

    name: str = ""
    tables: dict[str, tuple[str, ...]] = {}
    unique_by: dict[str, str] = {}  # table -> column that identifies a row across keys
    dtypes: dict[str, dict[str, str]] = {}  # table -> {column: "float" | "bool" | "list"}; others are text

    def __init__(self, settings: Settings, endpoints: Endpoints) -> None:
        self.settings = settings
        self.endpoints = endpoints

    @abstractmethod
    def keys(self, workspace: Workspace) -> list[str]:
        """Every key this dataset should eventually hold."""

    @abstractmethod
    def fetch(self, key: str) -> dict:
        """Call the API for one key and return the raw payload."""

    @abstractmethod
    def rows(self, key: str, raw: dict) -> dict[str, list[dict]]:
        """Validate the raw payload and return cleaned rows per table. Raises on bad data."""


class StopPointsDataset(Dataset):
    """Stations (the stop types in ``Settings.stop_types``) of each configured mode.

    A station served by several modes appears under each of them, so the export keeps one
    row per ``naptanId``.
    """

    name = "stop_points"
    tables = {"stop_points": ("naptanId", "stopType", "commonName", "lat", "lon")}
    unique_by = {"stop_points": "naptanId"}
    dtypes = {"stop_points": {"lat": "float", "lon": "float"}}

    def keys(self, workspace: Workspace) -> list[str]:
        return list(self.settings.modes)

    def fetch(self, key: str) -> dict:
        return self.endpoints.stops.by_mode(key)

    @non_empty
    def rows(self, key: str, raw: dict) -> dict[str, list[dict]]:
        collected: list[dict] = []
        for page in raw["pages"]:
            collected.extend(self._page(page))
        return {"stop_points": collected}

    @validated(StopPointPage)
    def _page(self, page: StopPointPage) -> list[dict]:
        wanted = set(self.settings.stop_types)
        return [
            {
                "naptanId": stop.naptanId,
                "stopType": stop.stopType,
                "commonName": stop.commonName,
                "lat": stop.lat,
                "lon": stop.lon,
            }
            for stop in page.stopPoints
            if stop.stopType in wanted
        ]


class LinesDataset(Dataset):
    name = "lines"
    tables = {"lines": ("id", "name", "modeName", "created", "modified", "serviceTypes")}
    dtypes = {"lines": {"serviceTypes": "list"}}

    def keys(self, workspace: Workspace) -> list[str]:
        return list(self.settings.modes)

    def fetch(self, key: str) -> dict:
        return self.endpoints.lines.lines_by_mode(key)

    @non_empty
    def rows(self, key: str, raw: dict) -> dict[str, list[dict]]:
        return self._parse(raw)

    @validated(LinesPayload)
    def _parse(self, payload: LinesPayload) -> dict[str, list[dict]]:
        return {"lines": [
            {
                "id": line.id,
                "name": line.name,
                "modeName": line.modeName,
                "created": line.created,
                "modified": line.modified,
                "serviceTypes": [service.name for service in line.serviceTypes],
            }
            for line in payload.lines
        ]}


class RouteSequenceDataset(Dataset):
    name = "route_sequences"
    tables = {"route_sequences": (
        "lineId", "direction", "isOutboundOnly", "mode", "routeName", "serviceType", "naptanIds",
    )}
    dtypes = {"route_sequences": {"isOutboundOnly": "bool", "naptanIds": "list"}}

    def keys(self, workspace: Workspace) -> list[str]:
        lines = workspace.rows(LinesDataset.name).get("lines", [])
        return sorted({row["id"] for row in lines})

    def fetch(self, key: str) -> dict:
        return self.endpoints.sequences.sequence(key)

    @non_empty
    def rows(self, key: str, raw: dict) -> dict[str, list[dict]]:
        return self._parse(raw)

    @validated(RouteSequence)
    def _parse(self, sequence: RouteSequence) -> dict[str, list[dict]]:
        return {"route_sequences": [
            {
                "lineId": sequence.lineId,
                "direction": sequence.direction,
                "isOutboundOnly": sequence.isOutboundOnly,
                "mode": sequence.mode,
                "routeName": route.name,
                "serviceType": route.serviceType,
                "naptanIds": list(route.naptanIds),
            }
            for route in sequence.orderedLineRoutes
        ]}


class TimetableDataset(Dataset):
    """Timetable between two consecutive stops of a line. The key is ``line|origin|destination``."""

    name = "timetables"
    tables = {
        "timetable_times": ("lineId", "origin", "destination", "stationIntervalId", "timeToArrival"),
        "timetable_schedules": (
            "lineId", "origin", "day", "start", "end",
            *(f"Interval_{i}" for i in INTERVAL_IDS),
        ),
    }
    dtypes = {
        "timetable_times": {"timeToArrival": "float"},
        "timetable_schedules": {f"Interval_{i}": "float" for i in INTERVAL_IDS},
    }

    def keys(self, workspace: Workspace) -> list[str]:
        pairs: set[str] = set()
        for row in workspace.rows(RouteSequenceDataset.name).get("route_sequences", []):
            stops = row["naptanIds"]
            for origin, destination in zip(stops, stops[1:]):
                pairs.add(PAIR_SEPARATOR.join((row["lineId"], origin, destination)))
        return sorted(pairs)

    def fetch(self, key: str) -> dict:
        line, origin, destination = key.split(PAIR_SEPARATOR)
        return self.endpoints.timetables.between(line, origin, destination)

    @non_empty
    def rows(self, key: str, raw: dict) -> dict[str, list[dict]]:
        line, origin, destination = key.split(PAIR_SEPARATOR)
        return self._parse(raw, line, origin, destination)

    @validated(Timetable)
    def _parse(self, document: Timetable, line: str, origin: str,
               destination: str) -> dict[str, list[dict]]:
        times: list[dict] = []
        schedules: list[dict] = []
        for route in document.timetable.routes:
            for station in route.stationIntervals:
                for interval in station.intervals:
                    if interval.stopId.upper() == destination.upper():
                        times.append({
                            "lineId": line,
                            "origin": origin,
                            "destination": destination,
                            "stationIntervalId": station.id,
                            "timeToArrival": interval.timeToArrival,
                        })
                        break  # first match per station interval, as the earlier scripts did
            for schedule in route.schedules:
                counts = dict.fromkeys(INTERVAL_IDS, 0)
                for journey in schedule.knownJourneys:
                    counts[journey.intervalId] += 1
                total = sum(counts.values())
                periods = schedule.periods
                row = {
                    "lineId": line,
                    "origin": origin,
                    "day": schedule.name,
                    "start": _clock(periods[0].fromTime) if periods else None,
                    "end": _clock(periods[-1].toTime) if periods else None,
                }
                # A schedule with no known journeys has no shares. It is left empty, not zero.
                for i in INTERVAL_IDS:
                    row[f"Interval_{i}"] = counts[i] / total if total else None
                schedules.append(row)
        return {"timetable_times": times, "timetable_schedules": schedules}


def _clock(value) -> str:
    return f"{value.hour:02d}:{value.minute:02d}"


def build_datasets(settings: Settings, endpoints: Endpoints) -> list[Dataset]:
    """The datasets in dependency order."""
    return [
        StopPointsDataset(settings, endpoints),
        LinesDataset(settings, endpoints),
        RouteSequenceDataset(settings, endpoints),
        TimetableDataset(settings, endpoints),
    ]


def export_map(datasets: Iterable[Dataset]) -> dict[str, TableSpec]:
    """Every silver table the datasets produce, as ``Workspace.export`` expects."""
    mapping: dict[str, TableSpec] = {}
    for dataset in datasets:
        for table, columns in dataset.tables.items():
            mapping[table] = TableSpec(
                dataset=dataset.name,
                columns=columns,
                unique=dataset.unique_by.get(table),
                dtypes=dataset.dtypes.get(table, {}),
            )
    return mapping
