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


# compute_backbone_qhr — Backbone Filtering for QHR (15-minute) Activity
# -----------------------------------------------------------------------
# Reads fact_edge_activity_qhr_staging (naptanid-keyed), resolves all
# dimension IDs, applies Disparity + GloSS backbone filters per
# (time_id, mode_id, kpi_id) graph slice, and writes
# fact_edge_ranking_qhr_staging (raw weights + alpha values, no ranks).
#
# Ranks are computed in load_Fact_EdgeRanking_qhr.sql with DENSE_RANK.
# Only the traffic KPI is available in QHR staging.
#
# PRE-REQUISITES (run in order):
#   1. load_transit_staging.Notebook    — dim_station_staging, dim_kpi_staging
#   2. load_qhr_activity.Notebook       — fact_edge_activity_qhr_staging
#   3. load_qhr_warehouse.sql           — Dim_Time QHR rows (time_ids 25–408)
#
# After this notebook: run load_Fact_EdgeRanking_qhr.sql in the Warehouse SQL Editor.
#
# Algorithms:
#   Disparity filter — Serrano, Boguñá & Vespignani (2009), PNAS 106:6483
#   GloSS filter     — Radicchi, Ramasco & Fortunato (2011), Phys Rev E 83:046101

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 1: Load QHR staging and resolve all integer FK IDs ────────────────────
# fact_edge_activity_qhr_staging columns:
#   origin_naptanid, dest_naptanid, mode, day, qhr_slot, kpi, value

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

df_qhr = spark.table("fact_edge_activity_qhr_staging")

# Verify data present
n_raw = df_qhr.count()
print(f"QHR staging rows: {n_raw:,}")
if n_raw == 0:
    raise RuntimeError("fact_edge_activity_qhr_staging is empty — run load_qhr_activity.Notebook first.")

# 1. Resolve naptanid → station_id via dim_station_staging
dim_station = spark.table("dim_station_staging").select(
    F.col("naptanid"),
    F.col("id").alias("station_id"),
)
df_qhr = (
    df_qhr
    .join(dim_station.withColumnRenamed("station_id", "origin_station_id")
                     .withColumnRenamed("naptanid",   "origin_naptanid"),
          on="origin_naptanid", how="inner")
    .join(dim_station.withColumnRenamed("station_id", "dest_station_id")
                     .withColumnRenamed("naptanid",   "dest_naptanid"),
          on="dest_naptanid", how="inner")
)
print(f"After naptanid → station_id join: {df_qhr.count():,} rows")

# 2. Resolve (day, qhr_slot) → time_id via dim_time_staging (QHR rows only)
df_time = (
    spark.table("dim_time_staging")
    .filter(F.col("granularity") == "qhr")
    .select("time_id", "day", F.col("interval").alias("qhr_slot"))
)
n_time = df_time.count()
print(f"QHR time rows in dim_time_staging: {n_time}")
if n_time == 0:
    raise RuntimeError("No QHR rows in dim_time_staging — run Cell 2b of load_transit_staging.Notebook first.")

df_qhr = df_qhr.join(df_time, on=["day", "qhr_slot"], how="inner")
print(f"After (day, qhr_slot) → time_id join: {df_qhr.count():,} rows")

# 3. Resolve mode → mode_id (alphabetical, matching Dim_Mode in warehouse)
#    dlr=1, overground=2, tube=3
modes_sorted = [r.mode for r in df_qhr.select("mode").distinct().orderBy("mode").collect()]
mode_map = {m: i + 1 for i, m in enumerate(modes_sorted)}
print("mode_id mapping:", mode_map)

# 4. Resolve kpi → kpi_id via dim_kpi_staging
kpi_map = {r.kpi: r.kpi_id for r in spark.table("dim_kpi_staging").select("kpi_id", "kpi").collect()}
print("kpi_id mapping:", kpi_map)
if "traffic" not in kpi_map:
    raise RuntimeError("'traffic' not found in dim_kpi_staging — run load_transit_staging.Notebook first.")

mode_udf = F.udf(lambda m: mode_map.get(m), IntegerType())
kpi_udf  = F.udf(lambda k: kpi_map.get(k),  IntegerType())

df_edges = (
    df_qhr
    .withColumn("mode_id", mode_udf("mode"))
    .withColumn("kpi_id",  kpi_udf("kpi"))
    .select("origin_station_id", "dest_station_id", "time_id", "mode_id", "kpi_id", "value")
    .filter(F.col("mode_id").isNotNull() & F.col("kpi_id").isNotNull())
    .cache()
)

n = df_edges.count()
n_time_ids = df_edges.select("time_id").distinct().count()
print(f"\nEdges ready for backbone: {n:,} rows, {n_time_ids} distinct QHR time_ids")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 2: Backbone algorithm definitions ───────────────────────────────────────
# Identical to compute_backbone_activity.Notebook Cell 2.

def disparity_filter(pdf):
    """
    Serrano et al. (2009) disparity filter.
    Uses total degree (in+out) with outgoing strength.
    Returns pdf with 'alpha' column added (lower alpha = more significant).
    """
    import numpy as np

    out_deg = pdf.groupby("origin_station_id").size().to_dict()
    in_deg  = pdf.groupby("dest_station_id").size().to_dict()
    out_str = pdf.groupby("origin_station_id")["value"].sum().to_dict()

    def total_degree(node):
        return out_deg.get(node, 0) + in_deg.get(node, 0)

    def integral(x, k):
        return ((1.0 - x) ** k) / ((k - 1.0) * (x - 1.0))

    def alpha(norm_w, k):
        return 1.0 - (k - 1.0) * (integral(norm_w, k) - integral(0.0, k))

    alphas = []
    for _, row in pdf.iterrows():
        i  = row["origin_station_id"]
        w  = float(row["value"])
        si = float(out_str.get(i, w))
        k  = float(total_degree(i))

        if k <= 1:
            alphas.append(0.0)
            continue

        norm_w = max(w / si, 1e-4) if si > 0 else 1e-4
        if norm_w >= 1.0:
            norm_w = 1.0 - 1e-4

        alphas.append(alpha(norm_w, k))

    pdf = pdf.copy()
    pdf["alpha"] = alphas
    return pdf


def gloss_filter(pdf):
    """
    Radicchi, Ramasco & Fortunato (2011) GloSS filter.
    Global null model: weights drawn i.i.d. from empirical distribution.
    Returns pdf with 'gloss_alpha' column added (lower = more significant).
    """
    import numpy as np

    weights = pdf["value"].values.astype(float)
    weights = np.where(weights <= 0, 1e-9, weights)

    if len(pdf) < 2:
        pdf = pdf.copy()
        pdf["gloss_alpha"] = 0.0
        return pdf

    out_deg = pdf.groupby("origin_station_id").size().to_dict()
    in_deg  = pdf.groupby("dest_station_id").size().to_dict()
    out_str = pdf.groupby("origin_station_id")["value"].sum().to_dict()
    in_str  = pdf.groupby("dest_station_id")["value"].sum().to_dict()

    k_max = max(max(out_deg.values()), max(in_deg.values()))
    w_max = float(weights.max())
    w_min = float(weights[weights > 0].min()) if (weights > 0).any() else 1e-9

    S = float((k_max + 1) * w_max)
    Q = max(int(np.ceil(np.log2(max(S / w_min, 2.0)))), 6)
    b = min(2 ** Q, 2048)

    bin_edges   = np.linspace(0.0, S, b + 1)
    bin_centers = (bin_edges[:-1] + bin_edges[1:]) / 2.0

    hist, _ = np.histogram(weights, bins=bin_edges)
    P_obs = hist.astype(float)
    if P_obs.sum() > 0:
        P_obs /= P_obs.sum()

    F = {}
    if k_max >= 2:
        P_fft   = np.fft.rfft(P_obs, n=b)
        P_power = P_fft.copy()
        for k in range(1, k_max):
            F[k] = np.fft.irfft(P_power, n=b).clip(0)
            P_power = P_power * P_fft

    gloss_alphas = []
    for _, row in pdf.iterrows():
        i  = row["origin_station_id"]
        j  = row["dest_station_id"]
        w  = float(row["value"])
        ki = out_deg.get(i, 1)
        kj = in_deg.get(j, 1)
        si = float(out_str.get(i, w))
        sj = float(in_str.get(j, w))

        if ki <= 1 or kj <= 1:
            gloss_alphas.append(0.0)
            continue

        ki1 = ki - 1
        kj1 = kj - 1
        fi_arr = F.get(ki1, np.zeros(b))
        fj_arr = F.get(kj1, np.zeros(b))

        valid = (P_obs > 0) & (bin_centers <= si) & (bin_centers <= sj)
        if not valid.any():
            gloss_alphas.append(1.0)
            continue

        w_t = bin_centers[valid]
        p_t = P_obs[valid]

        ri_idx = np.clip(((si - w_t) / S * b).astype(int), 0, b - 1)
        rj_idx = np.clip(((sj - w_t) / S * b).astype(int), 0, b - 1)

        vals  = p_t * fi_arr[ri_idx] * fj_arr[rj_idx]
        denom = vals.sum()
        numer = vals[w_t >= w].sum()

        gloss_alphas.append(float(numer / denom) if denom > 0 else 1.0)

    pdf = pdf.copy()
    pdf["gloss_alpha"] = gloss_alphas
    return pdf


print("Backbone functions defined.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 3: Apply both algorithms via applyInPandas ──────────────────────────────
# Each (time_id, mode_id, kpi_id) slice = one 15-minute directed graph snapshot.
# 384 QHR time_ids × 3 modes × 1 KPI (traffic) = up to 1,152 slices.

from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType

output_schema = StructType([
    StructField("origin_station_id", IntegerType()),
    StructField("dest_station_id",   IntegerType()),
    StructField("time_id",           IntegerType()),
    StructField("mode_id",           IntegerType()),
    StructField("kpi_id",            IntegerType()),
    StructField("weight",            DoubleType()),
    StructField("alpha",             DoubleType()),
    StructField("gloss_alpha",       DoubleType()),
])

def compute_backbones(pdf):
    """Run disparity + GloSS on one (time_id, mode_id, kpi_id) graph slice."""
    pdf = disparity_filter(pdf)
    pdf = gloss_filter(pdf)
    pdf = pdf.rename(columns={"value": "weight"})
    return pdf[["origin_station_id", "dest_station_id", "time_id", "mode_id", "kpi_id",
                "weight", "alpha", "gloss_alpha"]]

df_backbone = (
    df_edges
    .groupBy("time_id", "mode_id", "kpi_id")
    .applyInPandas(compute_backbones, schema=output_schema)
    .cache()
)

n = df_backbone.count()
print(f"QHR backbone computed: {n:,} edges with alpha + gloss_alpha")
print(f"Expected ~306,354 rows (= QHR edge activity rows loaded to warehouse)")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 4: Write fact_edge_ranking_qhr_staging → Lakehouse ─────────────────────
# Separate staging table from fact_edge_ranking_staging (period data).
# Ranks are computed in load_Fact_EdgeRanking_qhr.sql with DENSE_RANK.

df_backbone.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", True) \
    .saveAsTable("fact_edge_ranking_qhr_staging")

n = spark.table("fact_edge_ranking_qhr_staging").count()
print(f"fact_edge_ranking_qhr_staging: {n:,} rows written.")
print("\nNext step: run load_Fact_EdgeRanking_qhr.sql in the Warehouse SQL Editor.")


# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
