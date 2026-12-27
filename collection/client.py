"""HTTP access to the TfL Unified API.

``TflClient.get_json`` is the only place that touches the network. It maps HTTP
outcomes onto the error types in ``errors.py`` and never includes the query string in
an error or log message, because the query carries the application key.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from typing import Callable

from .decorators import log_call, retry, throttle
from .errors import (
    AccessError,
    CorruptPayloadError,
    MissingDataError,
    PermanentError,
    TransientError,
)
from .settings import Settings

Opener = Callable[[str, float], tuple[int, bytes]]

HTTP_ATTEMPTS = 3


USER_AGENT = "tfl-pipeline-collection/0.1"  # the API rejects Python's default User-Agent with HTTP 403


def default_opener(url: str, timeout: float) -> tuple[int, bytes]:
    """Perform a GET and return (status, body). HTTP error statuses are returned, not raised."""
    request = urllib.request.Request(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return response.status, response.read()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read()


class TflClient:
    """Authenticated GET requests against the TfL API, with retry and rate limiting."""

    def __init__(self, settings: Settings, opener: Opener = default_opener) -> None:
        self.settings = settings
        self._open = opener

    @retry(attempts=HTTP_ATTEMPTS, backoff=2.0)
    @throttle(lambda self: self.settings.min_interval)
    @log_call
    def get_json(self, path: str, params: dict[str, str] | None = None) -> object:
        """GET ``path`` and return the decoded JSON (a dict or a list)."""
        query = {**self.settings.auth_params(), **(params or {})}
        url = f"{self.settings.base_url}{path}"
        if query:
            url = f"{url}?{urllib.parse.urlencode(query)}"

        try:
            status, body = self._open(url, self.settings.timeout)
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            raise TransientError(f"network error calling {path}") from None

        if status in (401, 403):
            raise AccessError(f"{path}: HTTP {status}; check TFL_APP_ID and TFL_APP_KEY")
        if status in (400, 404):
            raise MissingDataError(f"{path}: HTTP {status}")
        if status == 429 or status >= 500:
            raise TransientError(f"{path}: HTTP {status}")
        if status != 200:
            raise PermanentError(f"{path}: unexpected HTTP {status}")

        try:
            return json.loads(body)
        except (json.JSONDecodeError, UnicodeDecodeError):
            text = body.decode("utf-8", errors="replace")
            raise CorruptPayloadError(f"{path}: body is not valid JSON", payload=text) from None
