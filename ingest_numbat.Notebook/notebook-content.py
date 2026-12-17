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

# ingest_numbat — NUMBAT outputs (2020 onwards) → transit_lh staging tables stg_numbat_*
# ---------------------------------------------------------------------------------------
# Inputs (Lakehouse Files):
#   raw/numbat/<year>/NBT<yy><DAY>_Outputs.xlsx        day-type output workbooks
#   raw/numbat/reference/PTSP Oasis for NUMBAT definitions.xlsx
#   raw/numbat/reference/station_nlc_2019.csv           legacy station crosswalk (NLC, mode → NaPTAN)
#   code/numbat.py                                      ingestion logic (tfl-fabric/pipeline/numbat.py)
# Outputs: stg_numbat_{stations, line_names, link_loads, edges, station_activity, dq}
#          (overwritten each run, all requested years together, keyed by dataset_id)
#          Files/logs/ingest_numbat.log (progress + traceback on failure)
# Then, in the Warehouse:  EXEC tfl.usp_load_numbat 'nbt20';  (once per dataset)
# 2019 is frozen legacy and is never ingested here.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

years = "2020,2021,2022,2023,2024,2025"

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import importlib.util
import sys
import traceback
from pathlib import Path

import pandas as pd

LOG = "Files/logs/ingest_numbat.log"
log_lines = []


def log(msg):
    print(msg)
    log_lines.append(str(msg))
    notebookutils.fs.put(LOG, "\n".join(log_lines), True)


def build_all():
    root = Path("/lakehouse/default/Files")
    spec = importlib.util.spec_from_file_location("numbat", root / "code" / "numbat.py")
    nb = importlib.util.module_from_spec(spec)
    sys.modules["numbat"] = nb          # required before exec_module (dataclasses look the module up)
    spec.loader.exec_module(nb)
    ref = root / "raw" / "numbat" / "reference"
    year_list = [int(y) for y in str(years).split(",") if y.strip()]
    assert all(y >= 2020 for y in year_list), "2019 is frozen legacy — not ingested"
    log(f"years={year_list}")
    frames = {}
    for y in year_list:
        out = nb.build_dataset(y, root / "raw" / "numbat" / str(y),
                               ref / "PTSP Oasis for NUMBAT definitions.xlsx", ref / "station_nlc_2019.csv")
        for name, df in out.items():
            frames.setdefault(name, []).append(df)
        dq = out["dq"]
        log(f"{y}: " + ", ".join(f"{k}={len(v):,}" for k, v in out.items())
            + f" | DQ errors={int((dq.severity == 'error').sum())} warnings={int((dq.severity == 'warning').sum())}")
    return frames


def write_staging(frames):
    """Delta tables with simple dtypes only (string / double)."""
    spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
    for name, parts in frames.items():
        df = pd.concat(parts, ignore_index=True)
        for c in df.columns:
            if str(df[c].dtype) in ("Int64", "Int32"):
                df[c] = df[c].astype("float64")
            elif df[c].dtype == object:
                df[c] = df[c].where(df[c].notna(), None).astype(object)
        sdf = spark.createDataFrame(df)
        if name == "stations":
            sdf = sdf.withColumn("mnlc", sdf["mnlc"].cast("int"))
        (sdf.write.format("delta").mode("overwrite").option("overwriteSchema", True)
            .saveAsTable(f"stg_numbat_{name}"))
        log(f"stg_numbat_{name}: {sdf.count():,} rows")


try:
    write_staging(build_all())
    log("DONE")
except Exception:
    log(traceback.format_exc())
    raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# DQ summary — any 'error' row blocks tfl.usp_load_numbat for that dataset
display(spark.sql("""
    SELECT dataset_id, severity, check_name, COUNT(*) AS n
    FROM stg_numbat_dq GROUP BY dataset_id, severity, check_name ORDER BY dataset_id, severity, check_name
"""))

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
