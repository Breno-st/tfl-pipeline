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

# export_static — static JSON files for the TfL page, per dataset (Phase 5)
# --------------------------------------------------------------------------
# Inputs: transit_wh tfl tables (read as Delta from OneLake); Files/code/export.py
#         (tfl-fabric/pipeline/export.py — endpoint ports of bt-bck, runs on the driver)
# mode = "export":   Files/export/v2/<dataset>/... + <dataset>/meta.json, then Files/export/v2/manifest.json
#                    (manifest = every <dataset>/meta.json present, so datasets can be re-exported alone)
#                    FROZEN-DATASET PROTECTION (export.plan_export): empty `datasets` = nbt20..nbt25 only. nbt19 (frozen legacy) is refused unless
#                    named AND allow_frozen=true AND an explicit additive `endpoints` list (period_distribution); then ONLY that file is written,
#                    meta.json is untouched, and the manifest is rebuilt from the existing metas under a new version. Unknown endpoints, a frozen
#                    dataset without authorisation / endpoints, or a legacy endpoint on a frozen dataset are rejected before anything is written.
# mode = "snapshot": Files/export_src/<dataset>/<table>.parquet (the same inputs, for local runs/tests; writes no export file)
# out_root: empty = the staging of the next publication (Files/export/v2, Log: Files/logs/export_static.log). Set = a VALIDATION destination Files/validation/<out_root>/ (new folder only:
#            a run refuses to start if it exists; own run.log; no manifest is written; Files/export and Files/logs are not touched). Nothing is ever published by this notebook.
# Then publish with scripts/publish_static.py.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

datasets = ""            # empty = every supported dataset that is NOT frozen (nbt20..nbt25); a frozen dataset must be named AND authorised
mode = "export"
endpoints = ""           # empty = the complete export; else only these endpoints (e.g. period_distribution): no meta.json is rewritten
allow_frozen = "false"   # "true" = explicit authorisation to touch a frozen dataset (nbt19: additive endpoints only, see export.plan_export)
out_root = ""            # empty = Files/export/v2 (staging); else a NEW validation folder under Files/validation/ (letters, digits, _ - / only)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import json
import os
import sys
import time
import traceback
import subprocess

try:                                   # the community similarity runs Louvain (networkx), as compute_gold does
    import networkx  # noqa: F401
except ImportError:
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "networkx"], check=True)
from datetime import datetime, timezone

import pandas as pd
from pyspark.sql import functions as F

WS = "<workspace-id>"
WH = "<warehouse-id>"          # transit_wh
ROOT = "/lakehouse/default/Files"
import re

if out_root:
    if not re.fullmatch(r"[A-Za-z0-9_\-]+(/[A-Za-z0-9_\-]+)*", out_root):
        raise ValueError(f"out_root {out_root!r} is not a plain relative folder name")
    OUT = f"{ROOT}/validation/{out_root}"
    LOG = f"Files/validation/{out_root}/run.log"
    if os.path.exists(OUT):
        raise FileExistsError(f"validation destination {OUT} already exists: refusing to write into it")
else:
    OUT = f"{ROOT}/export/v2"
    LOG = "Files/logs/export_static.log"
log_lines = []


def log(msg):
    print(msg)
    log_lines.append(str(msg))
    notebookutils.fs.put(LOG, "\n".join(log_lines), True)


def wh(table):
    return spark.read.format("delta").load(f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/{WH}/Tables/tfl/{table}")


sys.path.insert(0, f"{ROOT}/code")
import export  # noqa: E402
import gold  # noqa: E402

DIMS = {name: wh(name).toPandas() for name in
        ("Dim_Dataset", "Dim_DayType", "Bridge_DatasetDay", "Map_FrameDay", "Dim_Station", "Dim_Slot", "Dim_Mode",
         "Dim_KPI")}
FACTS = ("Fact_EdgeRanking", "Fact_StationActivity", "Fact_StationCommunity", "Fact_Community",
         "Fact_CommunityDendrogram")


def raw_period_flow(ds):
    """Raw passengers per directed pair, day and period (every line summed, on the dataset's edges): the passenger-flow
    population of the boundary-leakage metric, the same weights the traffic communities are built from."""
    e = wh("Dim_EdgeDataset").where(F.col("dataset_id") == ds).select(
        "dataset_id", "mode_id", "origin_station_id", "dest_station_id", "distance_km").toPandas()
    if ds == "nbt19":      # frozen legacy: the warehouse holds only the normalised KPI, so the raw loads come from the workbooks
        ll = gold.loads_input(pd.read_parquet(f"{ROOT}/loads19/link_load_nbt19.parquet"))
    else:
        ll = (wh("Fact_LinkLoad").where((F.col("dataset_id") == ds) & (F.col("slot_id") <= 6))
              .groupBy("dataset_id", "mode_id", "origin_station_id", "dest_station_id", "day_code", "slot_id")
              .agg(F.sum("passengers").alias("passengers")).toPandas())
    return gold.raw_period_weights(ll, e, gold.KPI_TRAFFIC, "passengers")


def raw_period_trains(ds):
    """Raw trains per directed pair, day and period (every line summed, on the dataset's edges): the original weight of the
    Service layer (from scripts/build_freq19.py's parquet for nbt19, scripts/build_freq.py's for 2020+); None for a dataset
    without the Service perspective."""
    src = f"{ROOT}/service19/link_freq_nbt19.parquet" if ds == "nbt19" else f"{ROOT}/service/link_freq_{ds}.parquet"
    if not os.path.exists(src):
        return None
    e = wh("Dim_EdgeDataset").where(F.col("dataset_id") == ds).select(
        "dataset_id", "mode_id", "origin_station_id", "dest_station_id", "distance_km").toPandas()
    lf = gold.service_input(pd.read_parquet(src))
    return gold.raw_period_weights(lf, e, gold.KPI_SERVICE, "trains")


def tables(ds):
    t = {name: wh(name).where(F.col("dataset_id") == ds).toPandas() for name in FACTS}
    t["RawPeriodFlow"] = raw_period_flow(ds)
    trains = raw_period_trains(ds)
    if trains is not None:
        t["RawPeriodTrains"] = trains
    t["EdgeKpiQhr"] = (wh("Fact_EdgeKpi").where((F.col("dataset_id") == ds) & (F.col("slot_id") > 100))
                       .groupBy("mode_id", "day_code", "slot_id", "kpi_id").agg(F.sum("value").alias("value"))
                       .toPandas())
    # raw passengers per directed connection and day (quarter-hour traffic rows summed): the traffic distribution
    t["EdgeTrafficDay"] = (wh("Fact_EdgeKpi").where((F.col("dataset_id") == ds) & (F.col("slot_id") > 100) & (F.col("kpi_id") == 4))
                           .groupBy("mode_id", "origin_station_id", "dest_station_id", "day_code")
                           .agg(F.sum("value").alias("value")).toPandas())
    # raw trains per directed connection and day (Service quarter-hour rows, kpi 7, summed): the train-frequency distribution
    t["EdgeServiceDay"] = (wh("Fact_EdgeKpi").where((F.col("dataset_id") == ds) & (F.col("slot_id") > 100) & (F.col("kpi_id") == 7))
                           .groupBy("mode_id", "origin_station_id", "dest_station_id", "day_code")
                           .agg(F.sum("value").alias("value")).toPandas())
    # distance (km) per directed connection of the dataset: the Structure layer of the community similarity (weight 1/km)
    t["EdgeDistance"] = (wh("Dim_EdgeDataset").where(F.col("dataset_id") == ds)
                         .select("mode_id", "origin_station_id", "dest_station_id", "distance_km").toPandas())
    t["Bridge_DatasetStation"] = wh("Bridge_DatasetStation").where(F.col("dataset_id") == ds).toPandas()
    try:      # design decision 2 corrected outgoing Disparity (sql/v2/15_disparity_outgoing.sql); absent until that script has been run
        t["Fact_EdgeDisparity"] = wh("Fact_EdgeDisparity").where(F.col("dataset_id") == ds).toPandas()
    except Exception as ex:          # noqa: BLE001 — missing table = legacy / not yet migrated export
        log(f"{ds}: no Fact_EdgeDisparity ({type(ex).__name__}); Disparity stays legacy")
    t["Fact_Assortativity"] = wh("Fact_Assortativity").where(F.col("dataset_id") == ds).toPandas()
    for name in ("Fact_OD_Demand", "Fact_LineEdge"):      # review note 4: the inputs of the corridor / disruption-consequence products (OD and segment time exist for nbt19 only)
        try:
            t[name] = wh(name).where(F.col("dataset_id") == ds).toPandas()
        except Exception as ex:          # noqa: BLE001 — table absent = no such input in this snapshot
            log(f"{ds}: no {name} ({type(ex).__name__})")
    if ds == "nbt19":    # LEGACY PARITY ONLY (review note 3): the community rows preserved when the 2019 communities were recomputed
        for src, name in (("Bak_nbt19_StationCommunity", "Legacy_StationCommunity"), ("Bak_nbt19_Community", "Legacy_Community"),
                          ("Bak_nbt19_CommunityDendrogram", "Legacy_CommunityDendrogram")):
            try:     # read only by export_local.py --parity (export.Views(legacy_parity=True)); the public export never uses them
                t[name] = wh(src).toPandas()
            except Exception as ex:          # noqa: BLE001 — no backup table = no legacy-parity snapshot
                log(f"{ds}: no {src} ({type(ex).__name__})")
    t.update({k: DIMS[k] for k in ("Dim_Station", "Dim_Slot", "Dim_Mode", "Dim_KPI")})
    return t


def dataset_days(ds):
    d = DIMS["Bridge_DatasetDay"][DIMS["Bridge_DatasetDay"].dataset_id == ds].merge(DIMS["Dim_DayType"])
    frame = DIMS["Map_FrameDay"].groupby("day_code").frame_day.apply(lambda s: sorted(x.lower() for x in s))
    return [{"code": r.day_code.lower(), "label": r.label, "frame": frame.get(r.day_code, [])}
            for r in d.sort_values("day_order").itertuples()]


def write_json(rel, obj):
    p = f"{OUT}/{rel}"
    os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w", encoding="utf-8") as fh:
        json.dump(obj, fh, separators=(",", ":"), allow_nan=False)


def export_dataset(ds, only=None):
    """only=None: the complete export + <dataset>/meta.json. only=[endpoints]: exactly those files, meta.json untouched
    (the selection and the frozen-dataset protection are export.plan_export / export.generate_dataset)."""
    t0 = time.perf_counter()
    info = DIMS["Dim_Dataset"].set_index("dataset_id").loc[ds]
    days = dataset_days(ds)
    codes = [d["code"] for d in days]
    v = export.Views(tables(ds), frozen=bool(info.is_frozen))      # frozen nbt19 keeps its legacy baseline endpoints
    log(f"{ds}: inputs {time.perf_counter() - t0:.0f}s, rankings={len(v.er):,} station_activity={len(v.sa):,}")
    done = export.generate_dataset(v, ds, info, codes, write_json, only, allow_frozen=ALLOW_FROZEN)
    if only is None:
        m = export.meta({"dataset_id": ds, **info.to_dict()}, days, len(done), v.assort is not None, v.has_service, v.flow is not None,
                        export.disparity_meta(v))
        write_json(f"{ds}/meta.json", m)
    log(f"{ds}: {len(done):,} files{'' if only is None else ' (endpoints ' + ','.join(only) + ' only; meta.json untouched)'} "
        f"({time.perf_counter() - t0:.0f}s)")


def write_manifest():
    metas = []
    for name in sorted(os.listdir(OUT)):
        f = f"{OUT}/{name}/meta.json"
        if os.path.exists(f):
            metas.append(json.load(open(f, encoding="utf-8")))
    version = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    write_json("manifest.json", {"version": version, "datasets": metas})
    log(f"manifest {version}: {[m['id'] for m in metas]}")


try:
    ALLOW_FROZEN = export._flag(allow_frozen, "allow_frozen")
    # resolve and validate everything BEFORE any file is written: a rejected request changes nothing
    plan = export.plan_export(datasets, endpoints, allow_frozen,
                              supported=sorted(DIMS["Dim_Dataset"].dataset_id),
                              frozen=[r.dataset_id for r in DIMS["Dim_Dataset"].itertuples() if bool(r.is_frozen)], mode=mode)
    log(f"mode={mode} plan={plan} allow_frozen={ALLOW_FROZEN}")
    for ds, only in plan:
        if mode == "snapshot":
            folder = f"{ROOT}/export_src/{ds}"
            os.makedirs(folder, exist_ok=True)
            for name, df in tables(ds).items():
                df.to_parquet(f"{folder}/{name}.parquet", index=False)
            for name in ("Dim_Dataset", "Dim_DayType", "Bridge_DatasetDay", "Map_FrameDay"):
                DIMS[name].to_parquet(f"{folder}/{name}.parquet", index=False)
            log(f"{ds}: snapshot written")
        else:
            export_dataset(ds, only)
    if mode != "snapshot" and not out_root:
        write_manifest()
    elif out_root and mode != "snapshot":
        log("validation destination: no manifest is written")
    log("DONE")
except Exception:
    log(traceback.format_exc())
    raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
