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

# compute_communities — Louvain Community Detection
# -------------------------------------------------
# Runs community detection from two perspectives only:
#
#   1. Traffic (passenger flow)
#      Source: fact_edge_activity_staging   KPI: 'traffic'   Weight: raw KPI value
#      Time-sliced: one graph per (time_id, mode_id) + one aggregate
#
#   2. Inverse distance  1/d  (geographic proximity)
#      Source: station coordinates (dim_station_staging)    Weight: 1 / haversine_km
#      Time-independent: aggregate only (geometry doesn't change)
#
# Runs entirely on the driver (toPandas) — no applyInPandas, no worker deps.
# Suitable for TfL-scale graphs (~300-500 stations, a few thousand edges).
#
# Writes:
#   fact_station_community_staging
#   dim_community_staging
#   fact_community_dendrogram_staging
#
# After this notebook: re-run Dim_KPI section of warehouse_load.sql if needed,
# then run community_load.sql.
#
# PRE-REQUISITE: load_transit_staging must have run first.
#                (It seeds dim_kpi_staging with traffic + distance kpi_ids.)

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 1: Load traffic edges and resolve integer FK IDs ────────────────────────
%pip install networkx
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType
import pandas as pd
import networkx as nx
import networkx.algorithms.community as nxc

print(f"networkx version: {nx.__version__}")
_has_louvain = hasattr(nxc, "louvain_communities")
print(f"louvain_communities available: {_has_louvain}")

# Load only traffic KPI from activity staging
df_ea = spark.table("fact_edge_activity_staging").filter(F.col("kpi") == "traffic")

df_time = (
    spark.table("dim_time_staging")
    .select("time_id", "day", F.col("interval").alias("period"))
)
df_ea = df_ea.join(df_time, on=["day", "period"], how="inner")

# Resolve mode_id: alphabetical ROW_NUMBER — matches warehouse_load.sql exactly
modes_sorted = [r.mode for r in df_ea.select("mode").distinct().orderBy("mode").collect()]
mode_map = {m: i + 1 for i, m in enumerate(modes_sorted)}
print("mode_id mapping:", mode_map)

# Read kpi_id for traffic from dim_kpi_staging (set by load_transit_staging)
kpi_map = {r.kpi: r.kpi_id for r in spark.table("dim_kpi_staging").select("kpi_id", "kpi").collect()}
traffic_kpi_id = kpi_map.get("traffic")
distance_kpi_id = kpi_map.get("distance")
print(f"traffic kpi_id={traffic_kpi_id}  distance kpi_id={distance_kpi_id}")

if traffic_kpi_id is None:
    raise ValueError("'traffic' not found in dim_kpi_staging — run load_transit_staging first.")

mode_udf = F.udf(lambda m: mode_map.get(m), IntegerType())

df_traffic = (
    df_ea
    .withColumn("mode_id", mode_udf("mode"))
    .withColumn("kpi_id",  F.lit(traffic_kpi_id).cast(IntegerType()))
    .select("origin_station_id", "dest_station_id", "time_id", "mode_id", "kpi_id", "value")
)
print(f"Traffic edges loaded: {df_traffic.count():,}")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 2: Community detection (driver-side) ────────────────────────────────────

import numpy as np
from scipy.cluster.hierarchy import linkage
from scipy.spatial.distance import squareform
from math import radians, cos, sin, asin, sqrt

COMMUNITY_COLORS = [
    "#0019A8", "#E32017", "#FFD300", "#00782A", "#F3A9BB", "#A0A5A9",
    "#9B0056", "#000000", "#00A0E2", "#76D0BD", "#EE7C0E", "#6950A1",
    "#84B817", "#CD8B00", "#E86A10", "#00B2A9",
]


def _build_graph(grp):
    """Merge directed edges into undirected weighted nx.Graph."""
    ew = {}
    for _, r in grp.iterrows():
        u, v, w = int(r.origin_station_id), int(r.dest_station_id), float(r.value)
        if u == v or w <= 0:
            continue
        k = (min(u, v), max(u, v))
        ew[k] = ew.get(k, 0.0) + w
    if not ew:
        return None
    G = nx.Graph()
    for (u, v), w in ew.items():
        G.add_edge(u, v, weight=w)
    return G


def _detect(G):
    """Run Louvain if available, else greedy modularity."""
    if _has_louvain:
        return nxc.louvain_communities(G, weight="weight", seed=42)
    return list(nxc.greedy_modularity_communities(G, weight="weight"))


def _build_dendrogram_rows(communities, G, mode_id, kpi_str, time_id):
    """
    Agglomerative average-linkage merge sequence over detected communities.
    Inter-community edge weight is the linkage criterion (high weight → merges first).
    Returns list of dicts for Fact_CommunityDendrogram.
    """
    n = len(communities)
    if n < 2:
        return []

    node_to_idx = {}
    for idx, node_set in enumerate(communities):
        for node in node_set:
            node_to_idx[node] = idx

    W = np.zeros((n, n))
    for u, v, data in G.edges(data=True):
        ia = node_to_idx.get(u)
        ib = node_to_idx.get(v)
        if ia is None or ib is None or ia == ib:
            continue
        w = data.get("weight", 1.0)
        W[ia, ib] += w
        W[ib, ia] += w

    max_w = W.max() or 1.0
    D = max_w - W
    np.fill_diagonal(D, 0)
    Z = linkage(squareform(D), method="average")

    id_map = {i: i for i in range(n)}
    next_id = n
    rows = []
    for level, (ai, bi, dist, _) in enumerate(Z):
        ca = id_map[int(ai)]
        cb = id_map[int(bi)]
        id_map[n + level] = next_id
        rows.append({
            "mode_id":      int(mode_id),
            "kpi":          kpi_str,
            "time_id":      time_id,
            "level":        level,
            "comm_a":       ca,
            "comm_b":       cb,
            "merge_weight": round(float(max_w - dist), 6),
            "parent_id":    next_id,
        })
        next_id += 1
    return rows


def run_communities(traffic_pd, dist_edges_pd, traffic_kpi_id, distance_kpi_id):
    """
    Run Louvain on:
      - traffic_pd: per (time_id, mode_id) slice + aggregate
      - dist_edges_pd: 1/d edges, aggregate only (time-independent)
    Returns (fact_df, dim_df, dendro_df).
    """
    fact_rows, dim_rows, dendro_rows = [], [], []
    METHOD = "louvain"

    # ── Traffic: per time slice ───────────────────────────────────────────────
    for (time_id, mode_id), grp in traffic_pd.groupby(["time_id", "mode_id"]):
        G = _build_graph(grp)
        if G is None or G.number_of_nodes() < 2:
            continue
        communities = _detect(G)
        mod = nxc.quality.modularity(G, communities, weight="weight")
        for cid, node_set in enumerate(communities):
            for node in node_set:
                fact_rows.append({"station_id": int(node), "time_id": int(time_id),
                                  "mode_id": int(mode_id), "kpi_id": int(traffic_kpi_id),
                                  "method": METHOD, "community_id": cid, "modularity": round(mod, 6)})
            dim_rows.append({"community_id": cid, "mode_id": int(mode_id),
                             "kpi_id": int(traffic_kpi_id), "time_id": int(time_id),
                             "method": METHOD, "size": len(node_set), "modularity": round(mod, 6),
                             "color": COMMUNITY_COLORS[cid % len(COMMUNITY_COLORS)]})
        dendro_rows.extend(_build_dendrogram_rows(communities, G, mode_id, "traffic", int(time_id)))

    # ── Traffic: aggregate across all time periods ────────────────────────────
    agg = (
        traffic_pd
        .groupby(["origin_station_id", "dest_station_id", "mode_id"])["value"]
        .sum().reset_index()
    )
    for mode_id, grp in agg.groupby("mode_id"):
        G = _build_graph(grp)
        if G is None or G.number_of_nodes() < 2:
            continue
        communities = _detect(G)
        mod = nxc.quality.modularity(G, communities, weight="weight")
        for cid, node_set in enumerate(communities):
            for node in node_set:
                fact_rows.append({"station_id": int(node), "time_id": None,
                                  "mode_id": int(mode_id), "kpi_id": int(traffic_kpi_id),
                                  "method": METHOD, "community_id": cid, "modularity": round(mod, 6)})
            dim_rows.append({"community_id": cid, "mode_id": int(mode_id),
                             "kpi_id": int(traffic_kpi_id), "time_id": None,
                             "method": METHOD, "size": len(node_set), "modularity": round(mod, 6),
                             "color": COMMUNITY_COLORS[cid % len(COMMUNITY_COLORS)]})
        dendro_rows.extend(_build_dendrogram_rows(communities, G, mode_id, "traffic", None))

    # ── Inverse distance 1/d: aggregate only (time-independent geometry) ──────
    if dist_edges_pd is not None and not dist_edges_pd.empty:
        for mode_id, grp in dist_edges_pd.groupby("mode_id"):
            G = _build_graph(grp)
            if G is None or G.number_of_nodes() < 2:
                continue
            communities = _detect(G)
            mod = nxc.quality.modularity(G, communities, weight="weight")
            for cid, node_set in enumerate(communities):
                for node in node_set:
                    fact_rows.append({"station_id": int(node), "time_id": None,
                                      "mode_id": int(mode_id), "kpi_id": int(distance_kpi_id),
                                      "method": METHOD, "community_id": cid, "modularity": round(mod, 6)})
                dim_rows.append({"community_id": cid, "mode_id": int(mode_id),
                                 "kpi_id": int(distance_kpi_id), "time_id": None,
                                 "method": METHOD, "size": len(node_set), "modularity": round(mod, 6),
                                 "color": COMMUNITY_COLORS[cid % len(COMMUNITY_COLORS)]})
            dendro_rows.extend(_build_dendrogram_rows(communities, G, mode_id, "distance", None))

    return pd.DataFrame(fact_rows), pd.DataFrame(dim_rows), pd.DataFrame(dendro_rows)


# ── Compute 1/d edges from station coordinates ────────────────────────────────

def _haversine_km(lat1, lon1, lat2, lon2):
    R = 6371.0
    lat1, lon1, lat2, lon2 = map(radians, [lat1, lon1, lat2, lon2])
    a = sin((lat2-lat1)/2)**2 + cos(lat1)*cos(lat2)*sin((lon2-lon1)/2)**2
    return 2 * R * asin(sqrt(a))

df_stations = (
    spark.table("dim_station_staging")
    .select(F.col("id").alias("station_id"), "lat", "lon")
    .distinct()
    .toPandas()
)
_coords = df_stations.drop_duplicates("station_id").set_index("station_id")[["lat", "lon"]].to_dict("index")

traffic_pd = df_traffic.toPandas()
_unique = traffic_pd[["origin_station_id", "dest_station_id", "mode_id"]].drop_duplicates()
_dist_rows = []
for _, row in _unique.iterrows():
    src = _coords.get(int(row.origin_station_id))
    tgt = _coords.get(int(row.dest_station_id))
    if src and tgt:
        d = _haversine_km(src["lat"], src["lon"], tgt["lat"], tgt["lon"])
        if d > 0:
            _dist_rows.append({
                "origin_station_id": int(row.origin_station_id),
                "dest_station_id":   int(row.dest_station_id),
                "mode_id":           int(row.mode_id),
                "value":             round(1.0 / d, 6),  # proximity: 1/km (closer = stronger bond)
            })
dist_edges_pd = pd.DataFrame(_dist_rows)
print(f"Traffic edges on driver: {len(traffic_pd):,}")
print(f"1/d distance edges: {len(dist_edges_pd):,} across {dist_edges_pd['mode_id'].nunique()} modes")

if distance_kpi_id is None:
    raise ValueError("'distance' not found in dim_kpi_staging — run compute_backbone_distance first.")

print("Running community detection...")
fact_pd, dim_pd, dendro_pd = run_communities(traffic_pd, dist_edges_pd, traffic_kpi_id, distance_kpi_id)
print(f"\nDone. fact rows: {len(fact_pd):,}  dim rows: {len(dim_pd):,}  dendro rows: {len(dendro_pd):,}")
print(fact_pd.groupby("kpi_id").size().rename("stations").to_string())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 3: Write staging tables → Lakehouse ────────────────────────────────────

from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType

fact_schema = StructType([
    StructField("station_id",   IntegerType()),
    StructField("time_id",      IntegerType()),
    StructField("mode_id",      IntegerType()),
    StructField("kpi_id",       IntegerType()),
    StructField("method",       StringType()),
    StructField("community_id", IntegerType()),
    StructField("modularity",   DoubleType()),
])

dim_schema = StructType([
    StructField("community_id", IntegerType()),
    StructField("mode_id",      IntegerType()),
    StructField("kpi_id",       IntegerType()),
    StructField("time_id",      IntegerType()),
    StructField("method",       StringType()),
    StructField("size",         IntegerType()),
    StructField("modularity",   DoubleType()),
    StructField("color",        StringType()),
])

spark.createDataFrame(fact_pd, schema=fact_schema) \
    .write.format("delta").mode("overwrite").option("overwriteSchema", True) \
    .saveAsTable("fact_station_community_staging")
n = spark.table("fact_station_community_staging").count()
print(f"fact_station_community_staging: {n:,} rows written.")

spark.createDataFrame(dim_pd, schema=dim_schema) \
    .write.format("delta").mode("overwrite").option("overwriteSchema", True) \
    .saveAsTable("dim_community_staging")
n = spark.table("dim_community_staging").count()
print(f"dim_community_staging: {n:,} rows written.")

print("\nNext step: run community_load.sql in the Warehouse SQL Editor.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 4: Write community dendrogram staging ───────────────────────────────────

from pyspark.sql.types import StructType, StructField, IntegerType, DoubleType, StringType

dendro_schema = StructType([
    StructField("mode_id",      IntegerType()),
    StructField("kpi",          StringType()),
    StructField("time_id",      IntegerType()),  # nullable — None = aggregate
    StructField("level",        IntegerType()),
    StructField("comm_a",       IntegerType()),
    StructField("comm_b",       IntegerType()),
    StructField("merge_weight", DoubleType()),
    StructField("parent_id",    IntegerType()),
])

spark.createDataFrame(dendro_pd, schema=dendro_schema) \
    .write.format("delta").mode("overwrite").option("overwriteSchema", True) \
    .saveAsTable("fact_community_dendrogram_staging")
n = spark.table("fact_community_dendrogram_staging").count()
print(f"fact_community_dendrogram_staging: {n:,} rows written.")
print(dendro_pd.groupby(["mode_id", "kpi"]).size().rename("merges").to_string())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
