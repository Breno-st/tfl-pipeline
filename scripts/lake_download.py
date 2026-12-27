"""Download a folder from transit_lh Files (OneLake) to a local directory, keeping relative paths.
Usage: python scripts/lake_download.py export_src/nbt19 <local dir>"""
import os
import sys
from pathlib import Path

from azure.identity import AzureCliCredential
from azure.storage.filedatalake import DataLakeServiceClient

WORKSPACE = os.environ.get("FABRIC_WORKSPACE_ID", "<workspace-id>")
LAKEHOUSE = os.environ.get("FABRIC_LAKEHOUSE_ID", "<lakehouse-id>")   # transit_lh

src, dst = sys.argv[1].strip("/"), Path(sys.argv[2])
fs = DataLakeServiceClient("https://onelake.dfs.fabric.microsoft.com",
                           credential=AzureCliCredential(process_timeout=120)).get_file_system_client(WORKSPACE)
base = f"{LAKEHOUSE}/Files/{src}"
n = 0
for p in fs.get_paths(path=base, recursive=True):
    if p.is_directory:
        continue
    target = dst / p.name[len(base) + 1:]
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_bytes(fs.get_file_client(p.name).download_file().readall())
    n += 1
print(f"{n} files -> {dst}")
