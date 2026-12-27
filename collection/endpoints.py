"""Endpoint classes: one per TfL resource the pipeline reads.

Each method returns the raw decoded payload as a dict, so the raw file can be stored
exactly as received. Validation happens later, in the datasets, against the pydantic
models. Paths are built with ``quote`` so identifiers cannot change the URL structure.
"""

from __future__ import annotations

from urllib.parse import quote

from .client import TflClient
from .decorators import log_call
from .errors import CorruptPayloadError, PermanentError

MAX_STOP_PAGES = 500


def _segment(value: str) -> str:
    return quote(value, safe="")


class _Endpoint:
    def __init__(self, client: TflClient) -> None:
        self._client = client


class StopPointEndpoint(_Endpoint):
    """``/StopPoint/Mode/{mode}``: every stop point of one mode, paged until the reported total.

    The stop-type search (``/StopPoint?stopTypes=``) used by the earlier scripts is no longer
    served by the API (HTTP 404), so stations are selected from the mode listing instead.
    """

    @log_call
    def by_mode(self, mode: str) -> dict:
        pages: list[dict] = []
        collected = 0
        page = 1
        while True:
            data = self._client.get_json(f"/StopPoint/Mode/{_segment(mode)}", {"page": str(page)})
            if not isinstance(data, dict):
                raise CorruptPayloadError(f"StopPoint page {page}: not an object", payload=data)
            pages.append(data)
            stops = data.get("stopPoints") or []
            total = data.get("total")
            if not isinstance(stops, list) or not isinstance(total, int):
                raise CorruptPayloadError(f"StopPoint page {page}: missing stopPoints or total",
                                          payload=data)
            collected += len(stops)
            if not stops or collected >= total:
                break
            page += 1
            if page > MAX_STOP_PAGES:
                raise PermanentError(f"StopPoint mode {mode}: more than {MAX_STOP_PAGES} pages")
        return {"mode": mode, "pages": pages}


class LineEndpoint(_Endpoint):
    """``/Line/Mode/{mode}``: every line that runs in one transport mode."""

    @log_call
    def lines_by_mode(self, mode: str) -> dict:
        data = self._client.get_json(f"/Line/Mode/{_segment(mode)}")
        return {"lines": data}


class RouteSequenceEndpoint(_Endpoint):
    """``/Line/{id}/Route/Sequence/all``: the ordered stops of each route of a line."""

    @log_call
    def sequence(self, line_id: str) -> dict:
        data = self._client.get_json(f"/Line/{_segment(line_id)}/Route/Sequence/all")
        return data  # type: ignore[return-value]


class TimetableEndpoint(_Endpoint):
    """``/Line/{id}/Timetable/{from}/to/{to}``: timetable between two consecutive stops."""

    @log_call
    def between(self, line_id: str, origin: str, destination: str) -> dict:
        path = (f"/Line/{_segment(line_id)}/Timetable/"
                f"{_segment(origin)}/to/{_segment(destination)}")
        return self._client.get_json(path)  # type: ignore[return-value]


class Endpoints:
    """Groups the endpoint objects that share one client."""

    def __init__(self, client: TflClient) -> None:
        self.stops = StopPointEndpoint(client)
        self.lines = LineEndpoint(client)
        self.sequences = RouteSequenceEndpoint(client)
        self.timetables = TimetableEndpoint(client)
