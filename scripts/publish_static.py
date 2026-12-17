import os
"""Publish the static export (transit_lh Files/export/v2, written by export_static.Notebook) to the
Azure Storage static website that serves the TfL page data.

Layout:  <container>/<prefix>/<version>/<dataset>/...json   gzip, Cache-Control immutable (1 year)
         <container>/<prefix>/manifest.json               no-cache-ish (5 min) — uploaded LAST, so the
                                                          switch to a new version is atomic
<version> comes from the export's manifest.json; old versions stay until --prune.
Before any upload (also --dry-run) scripts/publish_guard.py checks the staged frozen-2019 products against the published baseline
reference/protected_baseline.json and stops on a difference (no bypass option).
Usage (from tfl-fabric/, with .venv; az login on the storage tenant):
  python scripts/publish_static.py --dry-run
  python scripts/publish_static.py [--account <storage-account>] [--prune 2]
  python scripts/publish_static.py --key --rollback 20261029T181400Z   # point the site to a kept version"""
import argparse
import gzip
import json
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import publish_guard  # noqa: E402

from azure.identity import AzureCliCredential
from azure.storage.blob import BlobServiceClient, ContentSettings
from azure.storage.filedatalake import DataLakeServiceClient

WORKSPACE = os.environ.get("FABRIC_WORKSPACE_ID", "<workspace-id>")
LAKEHOUSE = os.environ.get("FABRIC_LAKEHOUSE_ID", "<lakehouse-id>")   # transit_lh
SRC = f"{LAKEHOUSE}/Files/export/v2"
IMMUTABLE = "public, max-age=31536000, immutable"
MANIFEST = "public, max-age=300"

ap = argparse.ArgumentParser()
ap.add_argument("--account", default=os.environ.get("STATIC_SITE_STORAGE_ACCOUNT", "<storage-account>"))
ap.add_argument("--container", default="$web")
ap.add_argument("--prefix", default="tfl/v2")
ap.add_argument("--dry-run", action="store_true")
ap.add_argument("--prune", type=int, help="keep only the newest N published versions")
ap.add_argument("--key", action="store_true", help="use the account key (via az CLI) instead of Entra ID")
ap.add_argument("--rollback", metavar="VERSION", help="point the site back to an already published version and exit")
a = ap.parse_args()

cred = AzureCliCredential(process_timeout=120)
lake = DataLakeServiceClient("https://onelake.dfs.fabric.microsoft.com", credential=cred).get_file_system_client(WORKSPACE)
manifest = json.loads(lake.get_file_client(f"{SRC}/manifest.json").download_file().readall())
version = manifest["version"]
files = [p.name for p in lake.get_paths(path=SRC, recursive=True)
         if not p.is_directory and not p.name.endswith("/manifest.json")]
print(f"export version {version}: {len(files):,} files, datasets {[d['id'] for d in manifest['datasets']]}")

# Fail-closed guard (P3): the staged protected frozen-2019 products must equal the approved published baseline
# (reference/protected_baseline.json; additive products and feature flags are allowed). Runs for --dry-run too, before any
# container client is used, and before every upload. No bypass option: a deliberate change = a reviewed change of the baseline.
if not a.rollback:      # a rollback only re-points the manifest to an already published version; it uploads nothing
    publish_guard.enforce(lake, SRC, manifest)

if a.key:
    key = subprocess.run(f"az storage account keys list -n {a.account} --query [0].value -o tsv", shell=True,
                         capture_output=True, text=True, check=True).stdout.strip()
    blob_cred = key
else:
    blob_cred = cred
container = BlobServiceClient(f"https://{a.account}.blob.core.windows.net", credential=blob_cred) \
    .get_container_client(a.container)
if a.dry_run:
    print(f"would upload to {a.account}/{a.container}/{a.prefix}/{version}/ and swap {a.prefix}/manifest.json")
    raise SystemExit

json_type = "application/json; charset=utf-8"

if a.rollback:
    # The per-version manifest is stored immutable; the root copy must carry the short cache header.
    src = container.get_blob_client(f"{a.prefix}/{a.rollback}/manifest.json")
    if not src.exists():
        raise SystemExit(f"{a.prefix}/{a.rollback}/ is not published (pruned?)")
    raw = src.download_blob().readall()
    body = gzip.decompress(raw) if raw[:2] == bytes([0x1F, 0x8B]) else raw   # gzip magic
    container.upload_blob(f"{a.prefix}/manifest.json", gzip.compress(body, 9), overwrite=True,
                          content_settings=ContentSettings(content_type=json_type, content_encoding="gzip",
                                                           cache_control=MANIFEST))
    print(f"manifest → {a.rollback} (browsers pick it up within 5 min)")
    raise SystemExit


def upload(name: str, data: bytes, cache: str):
    container.upload_blob(name, gzip.compress(data, 9), overwrite=True,
                          content_settings=ContentSettings(content_type=json_type, content_encoding="gzip",
                                                           cache_control=cache))


def copy(path: str) -> int:
    data = lake.get_file_client(path).download_file().readall()
    upload(f"{a.prefix}/{version}/{path[len(SRC) + 1:]}", data, IMMUTABLE)
    return len(data)


if container.get_blob_client(f"{a.prefix}/{version}/manifest.json").exists():   # written last → complete
    print(f"{a.prefix}/{version}/ already published, skipping upload")
else:
    with ThreadPoolExecutor(16) as pool:
        total = 0
        for i, n in enumerate(pool.map(copy, files), 1):
            total += n
            if i % 500 == 0:
                print(f"  {i:,}/{len(files):,}")
    body = json.dumps(manifest, separators=(",", ":")).encode()
    upload(f"{a.prefix}/{version}/manifest.json", body, IMMUTABLE)
    upload(f"{a.prefix}/manifest.json", body, MANIFEST)          # last: switches the site to this version
    print(f"published {len(files):,} files ({total / 1e6:.0f} MB raw) → {a.prefix}/{version}/; manifest swapped")

if a.prune:
    versions = sorted({b.name.split("/")[2] for b in container.list_blobs(name_starts_with=f"{a.prefix}/")
                       if b.name.count("/") >= 3})
    for old in versions[:-a.prune]:
        if old == version:
            continue
        names = [b.name for b in container.list_blobs(name_starts_with=f"{a.prefix}/{old}/")]
        with ThreadPoolExecutor(16) as pool:                  # one DELETE per blob (batch API fails with key auth)
            list(pool.map(container.delete_blob, names))
        print(f"pruned {old} ({len(names):,} blobs)")
