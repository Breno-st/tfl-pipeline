"""Command line for the collection layer.

    python -m collection run [--scheduled]   collect, reprocess, quality gate, publish
    python -m collection collect [--stage all|stop_points|lines|route_sequences|timetables]
    python -m collection reprocess           retry corrupt, missing and failed keys
    python -m collection publish             rebuild the parquet tables (offline, no API calls)
    python -m collection status              manifest counts per dataset
    python -m collection schedule            show the declared schedule and whether it is enabled

``run --scheduled`` is the entry point for a trigger: it does nothing while the schedule is
disabled. Exit codes: 0 done or skipped, 2 credentials rejected, 3 quality gate failed.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys

from .client import TflClient
from .collector import Collector, ReprocessFlow
from .datasets import build_datasets, export_map
from .endpoints import Endpoints
from .errors import AccessError
from .orchestration import Schedule, TflPipeline
from .settings import Settings
from .store import Workspace

log = logging.getLogger("collection")
STAGES = ("all", "stop_points", "lines", "route_sequences", "timetables")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m collection", description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("run", help="run every stage in order")
    run.add_argument("--scheduled", action="store_true",
                     help="called by a trigger: skip unless the schedule is enabled")
    collect = commands.add_parser("collect", help="collect keys that are not ok yet")
    collect.add_argument("--stage", choices=STAGES, default="all")
    commands.add_parser("reprocess", help="retry failed, corrupt and missing keys")
    commands.add_parser("publish", help="rebuild the parquet tables from validated rows")
    commands.add_parser("status", help="show manifest counts")
    commands.add_parser("schedule", help="show the declared schedule")
    args = parser.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = Settings.from_env()
    schedule = Schedule.from_env()
    workspace = Workspace(settings.bronze_dir, settings.silver_dir)

    if args.command == "schedule":
        print(json.dumps(schedule.describe(), indent=2))
        return 0
    if args.command == "status":
        print(json.dumps({"counts": workspace.status_counts(),
                          "bronze_dir": str(settings.bronze_dir),
                          "silver_dir": str(settings.silver_dir)}, indent=2))
        return 0

    # A scheduled call must not touch the network or the credentials while the schedule is off.
    if args.command == "run" and args.scheduled and not schedule.enabled:
        report = TflPipeline(workspace, [], settings.max_attempts, schedule).run(scheduled=True)
        print(json.dumps(report, indent=2))
        return 0

    datasets = build_datasets(settings, Endpoints(TflClient(settings)))
    if args.command != "publish" and not settings.app_key:
        log.warning("TFL_APP_KEY is not set: the API will reject the requests")

    try:
        if args.command == "run":
            report = TflPipeline(workspace, datasets, settings.max_attempts, schedule).run()
        elif args.command == "collect":
            report = {"datasets": Collector(workspace, settings.max_attempts)
                      .collect_pending(datasets, args.stage)}
            report["exported_rows"] = workspace.export(export_map(datasets))
        elif args.command == "reprocess":
            report = ReprocessFlow(workspace, datasets, settings.max_attempts).run()
        else:  # publish
            report = {"exported_rows": workspace.export(export_map(datasets))}
    except AccessError as exc:
        log.error("stopped: %s", exc)
        return 2

    workspace.save_report(report)
    print(json.dumps(report, indent=2, default=str))
    return 3 if report.get("status") == "gate_failed" else 0


if __name__ == "__main__":
    sys.exit(main())
