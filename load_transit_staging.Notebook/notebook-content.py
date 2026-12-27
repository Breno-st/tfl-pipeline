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

# load_transit_staging — Lakehouse Staging
# ------------------------------------------------
# This notebook writes ALL data to Delta staging tables in transit_lh.
# It does NOT touch transit_wh — Spark cannot write to Warehouse tables.
#
# After running this notebook, open the Warehouse SQL Editor and run:
#   warehouse_load.sql  (in store/transit_wh.Warehouse/)
# That T-SQL script reads from these staging tables and populates all Warehouse tables.
#
# PRE-REQUISITE (one-time, manual in Fabric UI):
#   Upload files from big-cities-transport/output/ into transit_lh Files:
#     Files/dimensions/dim_station.parquet
#     Files/dimensions/dim_line_edge.parquet
#     Files/dimensions/dim_edge.parquet
#     Files/dimensions/fact_station_activity.parquet
#     Files/edge_activity/fact_edge_activity.parquet

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 1: Load parquet files → Lakehouse staging Delta tables ─────────────────

staging_map = {
    "dim_station_staging":           "Files/dimensions/dim_station.parquet",
    "dim_line_edge_staging":         "Files/dimensions/dim_line_edge.parquet",
    "dim_edge_staging":              "Files/dimensions/dim_edge.parquet",
    "fact_station_activity_staging": "Files/facts/fact_station_activity.parquet",
    "fact_edge_activity_staging":    "Files/facts/fact_edge_activity.parquet",
}

for table_name, file_path in staging_map.items():
    df = spark.read.parquet(file_path)
    df.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable(table_name)
    print(f"  {table_name}: {df.count()} rows")

print("\nParquet staging complete.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 2: Build dim_time_staging (hardcoded — no parquet source) ──────────────
# 4 day types × 6 periods = 24 rows

time_rows = []
day_meta    = [("mtt", 1), ("fri", 5), ("sat", 6), ("sun", 7)]
period_meta = [
    ("Morning",  1), ("AM Peak", 2), ("Midday",  3),
    ("PM Peak",  4), ("Evening", 5), ("Late",    6),
]

time_id = 1
for day, day_order in day_meta:
    for period, period_order in period_meta:
        time_rows.append((time_id, day, period, day_order, period_order, "period"))
        time_id += 1

df_time = spark.createDataFrame(
    time_rows,
    schema=["time_id", "day", "interval", "day_order", "period_order", "granularity"]
)
df_time.write.format("delta").mode("overwrite").saveAsTable("dim_time_staging")
print(f"dim_time_staging: {df_time.count()} rows")

# Seed dim_kpi_staging with all activity KPIs + distance so all downstream
# notebooks (compute_backbone_activity, compute_communities) can resolve kpi_id
# without depending on each other.
from pyspark.sql import functions as F
df_ea_kpi = spark.table("fact_edge_activity_staging")
kpis_sorted = [r.kpi for r in df_ea_kpi.select("kpi").distinct().orderBy("kpi").collect()]
kpi_rows = [(i + 1, k) for i, k in enumerate(kpis_sorted)]
kpi_rows.append((len(kpis_sorted) + 1, "distance"))  # time-independent geometric KPI
df_kpi = spark.createDataFrame(kpi_rows, schema=["kpi_id", "kpi"])
df_kpi.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable("dim_kpi_staging")
print(f"dim_kpi_staging: {df_kpi.count()} rows — {[r.kpi for r in df_kpi.orderBy('kpi_id').collect()]}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import datetime

def _qhr_labels():
    """Generate 96 QHR slot strings starting at 05:00, wrapping at midnight."""
    labels = []
    minutes = 5 * 60  # start at 05:00
    for _ in range(96):
        start_h, start_m = divmod(minutes % (24 * 60), 60)
        end_m_total = (minutes + 15) % (24 * 60)
        end_h, end_m = divmod(end_m_total, 60)
        labels.append(f"{start_h:02d}{start_m:02d}-{end_h:02d}{end_m:02d}")
        minutes += 15
    return labels

qhr_labels = _qhr_labels()  # ['0500-0515', '0515-0530', ..., '0445-0500']

qhr_rows = []
time_id = 25  # continues after the 24 period rows
for day, day_order in [("mtt", 1), ("fri", 5), ("sat", 6), ("sun", 7)]:
    for qhr_idx, qhr_label in enumerate(qhr_labels):
        qhr_rows.append((time_id, day, qhr_label, day_order, 21 + qhr_idx, "qhr"))
        time_id += 1

df_qhr = spark.createDataFrame(
    qhr_rows,
    schema=["time_id", "day", "interval", "day_order", "period_order", "granularity"]
)
df_qhr.write.format("delta").mode("append").saveAsTable("dim_time_staging")
print(f"dim_time_staging qhr rows added: {df_qhr.count()} (time_ids 25–{time_id - 1})")
print(f"First QHR slot: {qhr_labels[0]}  Last: {qhr_labels[-1]}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 3: Inspect schemas (verify column names before running warehouse_load.sql) ─

print("=== dim_station_staging ===")
spark.table("dim_station_staging").printSchema()

print("=== dim_edge_staging ===")
spark.table("dim_edge_staging").printSchema()
spark.table("dim_edge_staging").show(3)

print("=== dim_line_edge_staging ===")
spark.table("dim_line_edge_staging").printSchema()

print("=== fact_station_activity_staging ===")
spark.table("fact_station_activity_staging").printSchema()
spark.table("fact_station_activity_staging").show(3)

print("=== fact_edge_activity_staging ===")
spark.table("fact_edge_activity_staging").printSchema()
spark.table("fact_edge_activity_staging").show(3)

# fact_od_demand_staging and dim_nlc_naptanid_staging are inspected in Cells 5 and 6

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 4: Summary counts ───────────────────────────────────────────────────────

tables = [
    "dim_time_staging", "dim_station_staging", "dim_edge_staging",
    "dim_line_edge_staging",
    "fact_station_activity_staging", "fact_edge_activity_staging",
]
print("Staging table row counts:")
for t in tables:
    n = spark.table(t).count()
    print(f"  {t}: {n:,}")

print("\nAll staging tables ready. Run warehouse_load.sql in the Warehouse SQL Editor.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 5: Load OD demand CSVs → fact_od_demand_staging ────────────────────────
# 12 files: 4 day types × 3 mode codes (DLR, LO, LU)
# Period IDs 2-7 = Early, AM Peak, Midday, PM Peak, Evening, Late (NUMBAT convention)
# PRE-REQUISITE: upload all 12 CSVs to Files/od/ in transit_lh

from functools import reduce
from pyspark.sql import functions as F

day_codes  = ["FRI", "MTT", "SAT", "SUN"]
mode_codes = ["DLR", "LO", "LU"]

dfs = []
for day in day_codes:
    for mode in mode_codes:
        path = f"Files/od/NBT19{day}2b_od__{mode}_tb_wf.csv"
        df = spark.read.option("header", True).option("inferSchema", True).csv(path)
        for p in range(2, 8):
            df = df.withColumnRenamed(str(p), f"p{p}")
        df = df.withColumn("day", F.lit(day.lower()))
        df = df.selectExpr(
            "mode_mnlc_o                                       AS nlc_o",
            "mode_mnlc_d                                       AS nlc_d",
            "day",
            "mode                                              AS mode_code",
            "stack(6, 2,p2, 3,p3, 4,p4, 5,p5, 6,p6, 7,p7)   AS (period_id, demand)",
        )
        dfs.append(df)

df_od = reduce(lambda a, b: a.union(b), dfs)
df_od.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable("fact_od_demand_staging")
print(f"fact_od_demand_staging: {df_od.count():,} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 6: Build NLC → naptanid lookup → dim_nlc_naptanid_staging ───────────────
# Source files are semicolon-delimited; columns: name_o;naptanid_o;name_d;naptanid_d;Mode
# PRE-REQUISITE: upload dlr_od.csv, overground_od.csv, tube_od.csv to Files/od/

mode_lookup = [
    ("dlr", "Files/od/dlr_od.csv"),
    ("lo",  "Files/od/overground_od.csv"),
    ("lu",  "Files/od/tube_od.csv"),
]

lookup_dfs = []
for mode_name, path in mode_lookup:
    df = spark.read.option("header", True).option("sep", ";").option("inferSchema", True).csv(path)
    df_o = df.select(
        F.col("name_o").cast("int").alias("nlc"),
        F.col("naptanid_o").alias("naptanid"),
        F.lit(mode_name).alias("mode"),
    )
    df_d = df.select(
        F.col("name_d").cast("int").alias("nlc"),
        F.col("naptanid_d").alias("naptanid"),
        F.lit(mode_name).alias("mode"),
    )
    lookup_dfs.append(df_o.union(df_d))

df_nlc = reduce(lambda a, b: a.union(b), lookup_dfs).distinct()
df_nlc.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable("dim_nlc_naptanid_staging")
print(f"dim_nlc_naptanid_staging: {df_nlc.count()} rows")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
