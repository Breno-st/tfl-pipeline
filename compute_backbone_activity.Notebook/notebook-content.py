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

# compute_backbone_activity — Backbone Filtering for Activity KPIs
# -----------------------------------------------------------------
# Reads fact_edge_activity_staging from transit_lh, applies two backbone
# filtering algorithms per (time_id, mode_id, kpi_id) graph slice, and
# writes fact_edge_ranking_staging (raw weights + alpha values, no ranks).
# Ranks are computed in load_Fact_EdgeRanking_activity.sql with DENSE_RANK.
#
# After this notebook completes, run load_Fact_EdgeRanking_activity.sql in the Warehouse SQL Editor.
#
# Algorithms:
#   Disparity filter — Serrano, Boguñá & Vespignani (2009), PNAS 106:6483
#   GloSS filter     — Radicchi, Ramasco & Fortunato (2011), Phys Rev E 83:046101
#
# PRE-REQUISITE: load_transit_data notebook + warehouse_load.sql must have run first.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 1: Load staging data and resolve integer FK IDs ────────────────────────
# fact_edge_activity_staging columns:
#   mode, origin_station_id (int), dest_station_id (int),
#   day, period, kpi, value, time_granularity

from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

df_ea = spark.table("fact_edge_activity_staging")

# Resolve time_id: join with dim_time_staging on (day, period=interval)
df_time = (
    spark.table("dim_time_staging")
    .select("time_id", "day", F.col("interval").alias("period"))
)
df_ea = df_ea.join(df_time, on=["day", "period"], how="inner")

# Resolve mode_id: alphabetical ROW_NUMBER — matches warehouse_load.sql Section 2 exactly
# (Dim_Mode uses ROW_NUMBER() OVER (ORDER BY mode) from fact_edge_activity_staging)
modes_sorted = [r.mode for r in df_ea.select("mode").distinct().orderBy("mode").collect()]
mode_map = {m: i + 1 for i, m in enumerate(modes_sorted)}
print("mode_id mapping:", mode_map)

# Resolve kpi_id: look up from dim_kpi_staging — must NOT recompute alphabetically from
# activity data alone because detect_communities overwrites dim_kpi_staging with extra
# KPIs (backbone_disparity, backbone_gloss) that shift all the activity kpi_ids.
kpi_map = {r.kpi: r.kpi_id for r in spark.table("dim_kpi_staging").select("kpi_id", "kpi").collect()}
print("kpi_id mapping:", kpi_map)

mode_udf = F.udf(lambda m: mode_map.get(m), IntegerType())
kpi_udf  = F.udf(lambda k: kpi_map.get(k),  IntegerType())

df_edges = (
    df_ea
    .withColumn("mode_id", mode_udf("mode"))
    .withColumn("kpi_id",  kpi_udf("kpi"))
    .select("origin_station_id", "dest_station_id", "time_id", "mode_id", "kpi_id", "value")
    .cache()
)

n = df_edges.count()
print(f"\nEdges loaded: {n:,}  ({len(modes_sorted)} modes × {len(kpi_map)} KPIs × 24 time slots)")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 2: Backbone algorithm definitions ───────────────────────────────────────

def disparity_filter(pdf):
    """
    Serrano et al. (2009) disparity filter.
    Uses total degree (in+out) with outgoing strength — matches 04_disparity_networkx.py.
    Returns pdf with 'alpha' column added (lower alpha = more significant backbone edge).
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
    Directed variant: uses out-degree/strength for origin, in-degree/strength for dest.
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

    # Bin the empirical weight distribution
    S = float((k_max + 1) * w_max)
    Q = max(int(np.ceil(np.log2(max(S / w_min, 2.0)))), 6)
    b = min(2 ** Q, 2048)

    bin_edges   = np.linspace(0.0, S, b + 1)
    bin_centers = (bin_edges[:-1] + bin_edges[1:]) / 2.0

    hist, _ = np.histogram(weights, bins=bin_edges)
    P_obs = hist.astype(float)
    if P_obs.sum() > 0:
        P_obs /= P_obs.sum()

    # Precompute F[k] = k-fold convolution of P_obs (probability k draws sum to s)
    # F[1] = P_obs, F[2] = P_obs ⊛ P_obs, ..., F[k_max-1]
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

        # Degree-1 node: full strength comes from this edge — trivially significant
        if ki <= 1 or kj <= 1:
            gloss_alphas.append(0.0)
            continue

        ki1 = ki - 1
        kj1 = kj - 1
        fi_arr = F.get(ki1, np.zeros(b))
        fj_arr = F.get(kj1, np.zeros(b))

        # Vectorised sum over all weight bins where remaining strengths are non-negative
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
# Each (time_id, mode_id, kpi_id) slice is one directed graph snapshot.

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
print(f"Backbone computed: {n:,} edges with alpha + gloss_alpha")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 4: Write fact_edge_ranking_staging → Lakehouse ─────────────────────────
# Ranks (weight_rnk, alpha_rnk, gloss_alpha_rnk) are NOT computed here.
# They are computed in load_Fact_EdgeRanking_activity.sql with DENSE_RANK after
# staging duplicates are collapsed — this avoids rank gaps caused by duplicate rows.

df_backbone.write \
    .format("delta") \
    .mode("overwrite") \
    .option("overwriteSchema", True) \
    .saveAsTable("fact_edge_ranking_staging")

n = spark.table("fact_edge_ranking_staging").count()
print(f"fact_edge_ranking_staging: {n:,} rows written.")
print("\nNext step: run load_Fact_EdgeRanking_activity.sql in the Warehouse SQL Editor.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
