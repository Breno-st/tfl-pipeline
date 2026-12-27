"""Pydantic models for the TfL payloads the pipeline uses.

Each model states what a valid payload looks like. A payload that does not match is
treated as corrupt, quarantined and reprocessed. Nothing is dropped silently: one
invalid item fails the whole payload, so the file is re-fetched rather than trimmed.

Extra fields in the API response are ignored. Strings are stripped of surrounding
whitespace before validation.
"""

from __future__ import annotations

import re

from pydantic import BaseModel, ConfigDict, Field, field_validator

# Bounding box for the TfL network (London and the Elizabeth line). Stops outside it are corrupt.
LAT_BOUNDS = (50.9, 52.0)
LON_BOUNDS = (-1.2, 0.8)  # covers the Elizabeth line west to Reading (about -0.97)
NAPTAN_PATTERN = r"^[A-Za-z0-9]{4,}$"
INTERVAL_IDS = range(0, 14)  # the timetable uses 14 time-of-day buckets (0 to 13)
MAX_SERVICE_HOUR = 30  # service day runs to about 06:00 the next morning; hour 28 is seen in the data


class _Payload(BaseModel):
    model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)


# --- StopPoint search: GET /StopPoint?stopTypes=...&page=... ---------------------------

class StopPoint(_Payload):
    naptanId: str = Field(pattern=NAPTAN_PATTERN)
    stopType: str = ""
    commonName: str = ""
    lat: float
    lon: float

    @field_validator("naptanId")
    @classmethod
    def _upper_naptan(cls, value: str) -> str:
        return value.upper()

    @field_validator("lat")
    @classmethod
    def _lat_in_london(cls, value: float) -> float:
        if not LAT_BOUNDS[0] <= value <= LAT_BOUNDS[1]:
            raise ValueError(f"latitude {value} is outside the London bounding box")
        return value

    @field_validator("lon")
    @classmethod
    def _lon_in_london(cls, value: float) -> float:
        if not LON_BOUNDS[0] <= value <= LON_BOUNDS[1]:
            raise ValueError(f"longitude {value} is outside the London bounding box")
        return value


class StopPointPage(_Payload):
    total: int = Field(ge=0)
    stopPoints: list[StopPoint] = Field(default_factory=list)


# --- Lines by mode: GET /Line/Mode/{modes} ----------------------------------------------

class ServiceType(_Payload):
    name: str = ""


class Line(_Payload):
    id: str = Field(min_length=1)
    name: str = ""
    modeName: str = Field(min_length=1)
    created: str | None = None
    modified: str | None = None
    serviceTypes: list[ServiceType] = Field(default_factory=list)


class LinesPayload(_Payload):
    lines: list[Line]


# --- Route sequence: GET /Line/{id}/Route/Sequence/all ----------------------------------

class OrderedRoute(_Payload):
    name: str = ""
    naptanIds: list[str] = Field(min_length=2)
    serviceType: str = ""

    @field_validator("naptanIds")
    @classmethod
    def _naptan_format(cls, values: list[str]) -> list[str]:
        for value in values:
            if not re.fullmatch(NAPTAN_PATTERN, value):
                raise ValueError(f"malformed naptan id {value!r}")
        return [value.upper() for value in values]


class RouteSequence(_Payload):
    lineId: str = Field(min_length=1)
    direction: str = ""
    isOutboundOnly: bool = False
    mode: str = ""
    orderedLineRoutes: list[OrderedRoute] = Field(min_length=1)


# --- Timetable: GET /Line/{id}/Timetable/{from}/to/{to} ---------------------------------

class TimeOfDay(_Payload):
    # TfL timetables run past midnight on the service day: hour 24 is 00:00 of the next day,
    # and values up to 28 appear in the live data. Hours are kept as TfL reports them.
    hour: int = Field(ge=0, le=MAX_SERVICE_HOUR)
    minute: int = Field(ge=0, le=59)


class Period(_Payload):
    fromTime: TimeOfDay
    toTime: TimeOfDay


class KnownJourney(_Payload):
    intervalId: int

    @field_validator("intervalId")
    @classmethod
    def _interval_range(cls, value: int) -> int:
        if value not in INTERVAL_IDS:
            raise ValueError(f"intervalId {value} is outside 0 to 13")
        return value


class Schedule(_Payload):
    name: str = ""
    knownJourneys: list[KnownJourney] = Field(default_factory=list)
    periods: list[Period] = Field(default_factory=list)


class TimetableInterval(_Payload):
    stopId: str = Field(min_length=1)
    timeToArrival: float = Field(ge=0)


class StationInterval(_Payload):
    id: str
    intervals: list[TimetableInterval] = Field(default_factory=list)


class TimetableRoute(_Payload):
    stationIntervals: list[StationInterval] = Field(default_factory=list)
    schedules: list[Schedule] = Field(default_factory=list)


class TimetableBody(_Payload):
    departureStopId: str = Field(min_length=1)
    routes: list[TimetableRoute] = Field(default_factory=list)


class Timetable(_Payload):
    timetable: TimetableBody
