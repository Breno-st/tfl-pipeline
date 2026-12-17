import os
"""Run SQL scripts against transit_wh from inside Fabric (when port 1433 is blocked locally).
Uploads the files to transit_lh Files/sql/, runs the run_sql notebook, prints Files/logs/run_sql.log.
Usage (from tfl-fabric/, with .venv):
  python scripts/run_sql_remote.py sql/v2/07_load_2020_2025.sql [more.sql ...]
  python scripts/run_sql_remote.py -q "SELECT COUNT(*) FROM tfl.Fact_LinkLoad"
Same guards as wh_run_sql.py: split on GO, stop at the first error, refuse writes to dbo."""
import subprocess
import sys
from pathlib import Path

from azure.identity import AzureCliCredential
from azure.storage.filedatalake import DataLakeServiceClient

WORKSPACE = os.environ.get("FABRIC_WORKSPACE_ID", "<workspace-id>")
LAKEHOUSE = os.environ.get("FABRIC_LAKEHOUSE_ID", "<lakehouse-id>")   # transit_lh
HERE = Path(__file__).resolve().parent

fs = DataLakeServiceClient("https://onelake.dfs.fabric.microsoft.com",
                           credential=AzureCliCredential(process_timeout=120)).get_file_system_client(WORKSPACE)
args = sys.argv[1:]
files = []                                   # (name under Files/sql/, bytes)
if args[:1] == ["-q"]:
    files.append(("adhoc.sql", " ".join(args[1:]).encode("utf-8")))
else:
    files = [(Path(a).name, Path(a).read_bytes()) for a in args]
for name, data in files:
    fs.get_file_client(f"{LAKEHOUSE}/Files/sql/{name}").upload_data(data, overwrite=True)
log = fs.get_file_client(f"{LAKEHOUSE}/Files/logs/run_sql.log")
if log.exists():
    log.delete_file()                        # never print a previous run's log

rc = subprocess.run([sys.executable, str(HERE / "fabric_notebook.py"), "run", "run_sql",
                     "scripts=" + ",".join(n for n, _ in files)]).returncode
print(log.download_file().readall().decode("utf-8", "replace") if log.exists() else
      "(no log — the notebook did not start; Fabric capacity runs one session at a time)")
sys.exit(rc)
