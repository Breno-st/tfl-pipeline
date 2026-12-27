"""Runtime settings, read from the environment.

Credentials are never written to the repository. Set them in your shell or in a
local ``.env`` loaded by your tooling (``.env`` is git-ignored):

    TFL_APP_ID    TfL application id (optional, raises the rate limit with TFL_APP_KEY)
    TFL_APP_KEY   TfL application key
    TFL_BRONZE_DIR   where validated raw payloads, the manifest and quarantine are written
                     (default data/raw/tfl_api; in Fabric: /lakehouse/default/Files/raw/tfl_api)
    TFL_SILVER_DIR   where the typed parquet tables are written
                     (default data/tfl_api; in Fabric: /lakehouse/default/Files/tfl_api)
    TFL_MAX_ATTEMPTS, TFL_MIN_INTERVAL, TFL_SCHEDULE_ENABLED, TFL_SCHEDULE_CRON  (optional)
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path
from typing import Mapping

DEFAULT_MODES: tuple[str, ...] = ("tube", "overground", "dlr", "elizabeth-line", "tram")
DEFAULT_STOP_TYPES: tuple[str, ...] = ("NaptanMetroStation", "NaptanRailStation")


@dataclass(frozen=True)
class Settings:
    base_url: str = "https://api.tfl.gov.uk"
    app_id: str = field(default="", repr=False)
    app_key: str = field(default="", repr=False)
    bronze_dir: Path = Path("data/raw/tfl_api")
    silver_dir: Path = Path("data/tfl_api")
    modes: tuple[str, ...] = DEFAULT_MODES
    stop_types: tuple[str, ...] = DEFAULT_STOP_TYPES
    max_attempts: int = 3
    min_interval: float = 0.5
    timeout: float = 30.0

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> "Settings":
        env = os.environ if environ is None else environ
        return cls(
            app_id=env.get("TFL_APP_ID", ""),
            app_key=env.get("TFL_APP_KEY", ""),
            bronze_dir=Path(env.get("TFL_BRONZE_DIR", "data/raw/tfl_api")),
            silver_dir=Path(env.get("TFL_SILVER_DIR", "data/tfl_api")),
            max_attempts=int(env.get("TFL_MAX_ATTEMPTS", "3")),
            min_interval=float(env.get("TFL_MIN_INTERVAL", "0.5")),
        )

    def auth_params(self) -> dict[str, str]:
        """Query parameters that identify the application, only for the values that are set."""
        params = {}
        if self.app_id:
            params["app_id"] = self.app_id
        if self.app_key:
            params["app_key"] = self.app_key
        return params
