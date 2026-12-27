"""Upload to transit_lh Files via OneLake (ADLS Gen2 API), using your Azure CLI login:
  raw/numbat/<year>/NBT*_Outputs.xlsx (+ definitions)   NUMBAT workbooks, every <year> folder ≥ 2020
  raw/numbat/reference/                                 Oasis definitions + legacy station crosswalk
  code/numbat.py, gold_base.py, gold.py, export.py, operations_synthesis.py, community_align.py, community_reference.py                    pipeline modules (re-run after editing them)
Skips data files already uploaded with the same size; code files are always uploaded.
Usage: python scripts/upload_numbat.py [--dry-run] [--years 2026] [--only <destination path under Files/>]"""
import os
import argparse
from pathlib import Path

from azure.identity import AzureCliCredential
from azure.storage.filedatalake import DataLakeServiceClient

WORKSPACE = os.environ.get("FABRIC_WORKSPACE_ID", "<workspace-id>")   # from the notebooks' lakehouse metadata
LAKEHOUSE = os.environ.get("FABRIC_LAKEHOUSE_ID", "<lakehouse-id>")   # transit_lh
SRC = Path(os.environ.get("NUMBAT_SRC", "<path-to-numbat-workbooks>"))
REPO = Path(__file__).resolve().parents[1]


def plan(years=None):
    """(local file, destination under Files/). years: None = every year folder ≥ 2020 under SRC."""
    found = sorted(int(d.name) for d in SRC.iterdir() if d.is_dir() and d.name.isdigit() and int(d.name) >= 2020)
    for year in (years or found):
        for f in sorted((SRC / str(year)).glob("NBT*")):
            if f.suffix.lower() in (".xlsx", ".xlsm") and not f.name.startswith("~$"):
                yield f, f"raw/numbat/{year}/{f.name}"
    yield SRC / "2024" / "PTSP Oasis for NUMBAT definitions.xlsx", "raw/numbat/reference/PTSP Oasis for NUMBAT definitions.xlsx"
    yield REPO / "reference" / "station_nlc_2019.csv", "raw/numbat/reference/station_nlc_2019.csv"
    yield REPO / "service19" / "link_freq_nbt19.parquet", "service19/link_freq_nbt19.parquet"   # scripts/build_freq19.py --out service19
    for y in (years or found):   # scripts/build_freq.py --out service: Service input (Link_Frequencies) of the 2020+ datasets
        yield REPO / "service" / f"link_freq_nbt{y % 100:02d}.parquet", f"service/link_freq_nbt{y % 100:02d}.parquet"
    yield REPO / "loads19" / "link_load_nbt19.parquet", "loads19/link_load_nbt19.parquet"       # scripts/build_loads19.py --out loads19
    yield SRC.parent.parent / "output" / "dimensions" / "dim_line_edge.parquet", "dimensions/dim_line_edge.parquet"      # corrected generator output: 1,028 rows incl. the Northern line
    yield REPO / "pipeline" / "numbat.py", "code/numbat.py"
    yield REPO / "pipeline" / "gold_base.py", "code/gold_base.py"       # edge / service KPI base layer; gold.py imports it, so upload both
    yield REPO / "pipeline" / "gold.py", "code/gold.py"
    yield REPO / "pipeline" / "export.py", "code/export.py"
    yield REPO / "pipeline" / "community_align.py", "code/community_align.py"
    yield REPO / "pipeline" / "community_reference.py", "code/community_reference.py"
    yield REPO / "pipeline" / "crosslayer.py", "code/crosslayer.py"      # review note 3 cross-layer analytics (compute_gold mode=crosslayer)
    yield REPO / "pipeline" / "corridor.py", "code/corridor.py"          # review note 4 corridor indicators (compute_gold mode=corridor)
    yield REPO / "pipeline" / "disruption.py", "code/disruption.py"      # review note 4 edge-closure consequence model (compute_gold mode=disruption)
    yield REPO / "pipeline" / "operations_synthesis.py", "code/operations_synthesis.py"   # I6H operations-synthesis endpoint (needs code/crosslayer.py)


ap = argparse.ArgumentParser()
ap.add_argument("--dry-run", action="store_true")
ap.add_argument("--only")
ap.add_argument("--years", help="comma-separated years (default: every year folder ≥ 2020)")
args = ap.parse_args()

fs = DataLakeServiceClient("https://onelake.dfs.fabric.microsoft.com",
                           credential=AzureCliCredential(process_timeout=120)).get_file_system_client(WORKSPACE)
years = [int(y) for y in args.years.split(",")] if args.years else None
items = [p for p in plan(years) if not args.only or p[1] == args.only]
total = 0
for local, rel in items:
    size = local.stat().st_size
    total += size
    fc = fs.get_file_client(f"{LAKEHOUSE}/Files/{rel}")
    try:
        if not rel.startswith("code/") and fc.get_file_properties().size == size:
            print(f"skip (exists) {rel}")
            continue
    except Exception:
        pass
    if args.dry_run:
        print(f"would upload {rel} {size / 1e6:.1f} MB")
        continue
    with open(local, "rb") as fh:
        fc.upload_data(fh, overwrite=True, length=size, max_concurrency=4, chunk_size=8 * 1024 * 1024)
    assert fc.get_file_properties().size == size, f"size mismatch {rel}"
    print(f"uploaded {rel} {size / 1e6:.2f} MB")
print(f"{len(items)} files, {total / 1e6:.0f} MB")
