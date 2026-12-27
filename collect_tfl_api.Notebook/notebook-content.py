# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "synapse_pyspark"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "<lakehouse-id>",
# META       "default_lakehouse_name": "transit_lh",
# META       "default_lakehouse_workspace_id": "<workspace-id>",
# META       "known_lakehouses": [
# META         {
# META           "id": "<lakehouse-id>"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# collect_tfl_api — TfL Unified API → bronze (validated JSON) → silver parquet tables
# ---------------------------------------------------------------------------------------
# Runs the collection pipeline in tfl-pipeline/collection/: collect, reprocess, quality gate, publish.
#
# Inputs:  the TfL API (credentials from Azure Key Vault, never stored in the notebook)
#          code/collection/                              the collection package (upload the folder)
# Outputs: Files/raw/tfl_api/<dataset>/<key>.json        bronze: validated payloads, checksummed
#          Files/raw/tfl_api/_quarantine/                payloads that failed validation
#          Files/raw/tfl_api/manifest.json, last_run.json
#          Files/tfl_api/<table>.parquet                 silver-ready typed tables (after the gate)
#          Files/logs/collect_tfl_api.log
#
# The run FAILS (raises) when the quality gate fails, so a Fabric pipeline shows it as failed and
# nothing is published. Set `scheduled = True` when a trigger calls this notebook: it then does
# nothing unless TFL_SCHEDULE_ENABLED=true is set for the session (see collection/orchestration.py),
# so a schedule left configured but "off" costs nothing.
#
# STATUS: written to mirror the other notebooks; not yet run in Fabric.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

scheduled = False                       # True when called by a trigger (honours the schedule switch)
schedule_enabled = "false"              # "true" turns the schedule on for this session
key_vault_url = "<key-vault-url>"       # e.g. https://<vault-name>.vault.azure.net/
app_id_secret = "tfl-app-id"            # secret names in that vault
app_key_secret = "tfl-app-key"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
import os
import sys
import traceback

LOG = "Files/logs/collect_tfl_api.log"
log_lines = []


def log(message):
    print(message)
    log_lines.append(message)


def write_log():
    notebookutils.fs.put(LOG, "\n".join(log_lines), True)


sys.path.insert(0, "/lakehouse/default/Files/code")
os.environ["TFL_BRONZE_DIR"] = "/lakehouse/default/Files/raw/tfl_api"
os.environ["TFL_SILVER_DIR"] = "/lakehouse/default/Files/tfl_api"
os.environ["TFL_SCHEDULE_ENABLED"] = schedule_enabled

try:
    if scheduled and schedule_enabled.strip().lower() not in ("1", "true", "yes", "on"):
        log("schedule disabled: nothing to do")
    else:
        os.environ["TFL_APP_ID"] = notebookutils.credentials.getSecret(key_vault_url, app_id_secret)
        os.environ["TFL_APP_KEY"] = notebookutils.credentials.getSecret(key_vault_url, app_key_secret)

        from collection.client import TflClient
        from collection.datasets import build_datasets
        from collection.endpoints import Endpoints
        from collection.orchestration import Schedule, TflPipeline
        from collection.settings import Settings
        from collection.store import Workspace

        settings = Settings.from_env()
        workspace = Workspace(settings.bronze_dir, settings.silver_dir)
        datasets = build_datasets(settings, Endpoints(TflClient(settings)))
        report = TflPipeline(workspace, datasets, settings.max_attempts, Schedule.from_env()).run(
            scheduled=scheduled)
        workspace.save_report(report)
        log(json.dumps(report, indent=2, default=str))
        if report["status"] == "gate_failed":
            raise RuntimeError("quality gate failed: nothing was published (see last_run.json)")
except Exception:
    log(traceback.format_exc())
    write_log()
    raise
write_log()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
