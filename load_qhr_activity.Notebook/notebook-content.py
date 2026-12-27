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

# ── Cell 1: Load QHR parquets → Lakehouse staging Delta tables ──────────────────
# Columns written as-is from parquets:
#   fact_station_activity_qhr_staging: naptanid, day, qhr_slot, mode, entries, exits
#   fact_edge_activity_qhr_staging:    origin_naptanid, dest_naptanid, mode, day, qhr_slot, kpi, value

df_sa = spark.read.parquet("Files/qhr/fact_station_activity_qhr.parquet")
df_sa.write.format("delta").mode("overwrite").option("overwriteSchema", True) \
    .saveAsTable("fact_station_activity_qhr_staging")
print(f"fact_station_activity_qhr_staging: {df_sa.count():,} rows")
print(f"  Schema: {df_sa.dtypes}")
df_sa.groupBy("day").count().orderBy("day").show()

df_ea = spark.read.parquet("Files/qhr/fact_edge_activity_qhr.parquet")
df_ea.write.format("delta").mode("overwrite").option("overwriteSchema", True) \
    .saveAsTable("fact_edge_activity_qhr_staging")
print(f"fact_edge_activity_qhr_staging: {df_ea.count():,} rows")
print(f"  Schema: {df_ea.dtypes}")
df_ea.groupBy("day").count().orderBy("day").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 2: Verify QHR Dim_Time rows exist ───────────────────────────────────────
# Cell 2b of load_transit_staging.Notebook must have run first.
# If this shows 0 qhr rows, re-run load_transit_staging.Notebook.

from pyspark.sql import functions as F

dim_time = spark.table("dim_time_staging")
summary = dim_time.groupBy("granularity").count().collect()
print("dim_time_staging by granularity:")
for row in summary:
    print(f"  {row['granularity']}: {row['count']:,} rows")

qhr_count = dim_time.filter(F.col("granularity") == "qhr").count()
if qhr_count == 0:
    raise RuntimeError("No QHR rows in dim_time_staging — run Cell 2b of load_transit_staging.Notebook first.")
print(f"\nOK: {qhr_count} QHR time rows ready.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 3: Final summary ────────────────────────────────────────────────────────

print("=== QHR staging ready ===")
for t in ["fact_station_activity_qhr_staging", "fact_edge_activity_qhr_staging"]:
    n = spark.table(t).count()
    print(f"  {t}: {n:,}")

print("\nRun load_qhr_warehouse.sql in the Warehouse SQL Editor.")
print("The SQL will JOIN against Dim_Mode, Dim_Time, Dim_KPI, and Dim_Station")
print("to resolve all integer keys before inserting into the warehouse fact tables.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
