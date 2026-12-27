"""Data collection for the TfL pipeline.

Fetches the TfL Unified API, validates each payload with pydantic and writes clean tables.
Validated payloads are stored as bronze files; corrupt or missing data is quarantined and
reprocessed; typed parquet tables are published after a quality gate.
See ``python -m collection --help``.
"""

from .client import TflClient
from .collector import Collector, ReprocessFlow
from .datasets import build_datasets
from .endpoints import Endpoints
from .orchestration import QualityGate, Schedule, TflPipeline
from .settings import Settings
from .store import TableSpec, Workspace

__all__ = [
    "Collector",
    "Endpoints",
    "QualityGate",
    "ReprocessFlow",
    "Schedule",
    "Settings",
    "TableSpec",
    "TflClient",
    "TflPipeline",
    "Workspace",
    "build_datasets",
]
