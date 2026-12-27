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

# ── Cell 1: Load parquet → fact_distance_backbone_staging ───────────────────────

df = spark.read.parquet("Files/edge_rankings/distance/distance_backbone.parquet")

df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", True) \
    .saveAsTable("fact_distance_backbone_staging")

n = df.count()
print(f"fact_distance_backbone_staging: {n:,} rows")
df.printSchema()
df.show(5)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

from pyspark.sql import functions as F

df_kpi = spark.table("dim_kpi_staging")
existing_kpis = [r.kpi for r in df_kpi.select("kpi").collect()]
print(f"Existing KPIs in dim_kpi_staging: {existing_kpis}")

if "distance" not in existing_kpis:
    max_id = df_kpi.agg(F.max("kpi_id")).collect()[0][0] or 0
    df_distance_kpi = spark.createDataFrame([(max_id + 1, "distance")], schema=["kpi_id", "kpi"])
    df_kpi_updated = df_kpi.union(df_distance_kpi)
    df_kpi_updated.write \
        .format("delta") \
        .mode("overwrite") \
        .option("overwriteSchema", True) \
        .saveAsTable("dim_kpi_staging")
    print(f"Added 'distance' as kpi_id={max_id + 1}")
else:
    print("'distance' already in dim_kpi_staging — no change needed.")

spark.table("dim_kpi_staging").orderBy("kpi_id").show()

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 3: Verify ───────────────────────────────────────────────────────────────
from pyspark.sql import functions as F

print("fact_distance_backbone_staging by mode:")
spark.table("fact_distance_backbone_staging") \
    .groupBy("mode") \
    .agg(F.count("*").alias("rows"), F.avg("alpha").alias("avg_alpha"),
         F.avg("gloss_alpha").alias("avg_gloss_alpha")) \
    .orderBy("mode") \
    .show()

print("\nNext step: run load_Fact_EdgeRanking_distance.sql in the Warehouse SQL Editor.")
print("Also re-run warehouse_load.sql Step 3 (Dim_KPI) if 'distance' was just added.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
