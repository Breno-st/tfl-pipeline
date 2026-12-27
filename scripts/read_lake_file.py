"""Print a text file from transit_lh Files (OneLake). Usage: python scripts/read_lake_file.py logs/ingest_numbat.log"""
import sys
from azure.identity import AzureCliCredential
from azure.storage.filedatalake import DataLakeServiceClient
fs = DataLakeServiceClient("https://onelake.dfs.fabric.microsoft.com",
                           credential=AzureCliCredential(process_timeout=120)).get_file_system_client(
    "<workspace-id>")
print(fs.get_file_client(f"<lakehouse-id>/Files/{sys.argv[1]}").download_file().readall()
      .decode("utf-8", "replace"))
