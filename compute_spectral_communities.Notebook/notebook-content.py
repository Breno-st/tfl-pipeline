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

# ── Cell 1: Load traffic edges (same as compute_communities) ─────────────────
%pip install networkx
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType
import pandas as pd
import networkx as nx
import numpy as np

print("Spectral Coarse-Graining community detection — Gfeller & De Los Rios, PRL 2007")

df_ea = spark.table("fact_edge_activity_staging").filter(F.col("kpi") == "traffic")

df_time = (
    spark.table("dim_time_staging")
    .select("time_id", "day", F.col("interval").alias("period"))
)
df_ea = df_ea.join(df_time, on=["day", "period"], how="inner")

modes_sorted = [r.mode for r in df_ea.select("mode").distinct().orderBy("mode").collect()]
mode_map = {m: i + 1 for i, m in enumerate(modes_sorted)}
print("mode_id mapping:", mode_map)

kpi_map = {r.kpi: r.kpi_id for r in spark.table("dim_kpi_staging").select("kpi_id", "kpi").collect()}
traffic_kpi_id  = kpi_map.get("traffic")
distance_kpi_id = kpi_map.get("distance")
print(f"traffic kpi_id={traffic_kpi_id}  distance kpi_id={distance_kpi_id}")

if traffic_kpi_id is None:
    raise ValueError("'traffic' not found in dim_kpi_staging — run load_transit_staging first.")
if distance_kpi_id is None:
    raise ValueError("'distance' not found in dim_kpi_staging — run compute_backbone_distance first.")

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

# ── Cell 2: SCG algorithm + community detection ──────────────────────────────

from math import radians, cos, sin, asin, sqrt

COMMUNITY_COLORS = [
    "#0019A8", "#E32017", "#FFD300", "#00782A", "#F3A9BB", "#A0A5A9",
    "#9B0056", "#000000", "#00A0E2", "#76D0BD", "#EE7C0E", "#6950A1",
    "#84B817", "#CD8B00", "#E86A10", "#00B2A9",
]

METHOD = "spectral"
SCG_BINS = 15  # I — equal-width bins per eigenvector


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


def _spectral_cg_detect(G, I=SCG_BINS):
    """
    Spectral Coarse-Graining — Gfeller & De Los Rios, PRL 2007.
    Groups nodes by their position in the left eigenvector space of the
    stochastic (column-normalised) transition matrix W.
    """
    nodes = list(G.nodes())
    n = len(nodes)

    if n < 3:
        # Trivial graph — return each node as its own singleton community
        return [frozenset([node]) for node in nodes]

    A = nx.to_numpy_array(G, nodelist=nodes, weight="weight")

    # Stochastic matrix: column-normalised (W_ij = A_ij / sum_l A_lj)
    col_sums = A.sum(axis=0)
    col_sums[col_sums == 0] = 1.0
    W = A / col_sums[np.newaxis, :]

    # Left eigenvectors of W = right eigenvectors of W^T
    eigenvalues, left_vecs = np.linalg.eig(W.T)
    # Use real parts (W is not symmetric for directed graphs; imaginary parts are negligible)
    eigenvalues = eigenvalues.real
    left_vecs   = left_vecs.real

    # Sort descending by eigenvalue; eigenvalues[0] ≈ 1 (stationary distribution)
    idx = np.argsort(-eigenvalues)
    eigenvalues = eigenvalues[idx]
    left_vecs   = left_vecs[:, idx]

    # Eigengap heuristic: choose S = number of slow modes where the gap is largest
    # among the top-20 non-trivial eigenvalues (skip the stationary λ≈1)
    top_ev = eigenvalues[1:min(n, 21)]
    if len(top_ev) > 1:
        gaps = top_ev[:-1] - top_ev[1:]
        S = int(np.argmax(gaps)) + 1
    else:
        S = 1
    S = max(1, min(S, 10))  # clamp to [1, 10]

    # Retain S slow-mode eigenvectors (skip stationary at index 0)
    vecs = left_vecs[:, 1:S + 1]  # shape (n, S)

    def bin_vec(v):
        lo, hi = v.min(), v.max()
        if hi == lo:
            return np.zeros(n, dtype=int)
        return np.floor((v - lo) / (hi - lo + 1e-12) * I).astype(int).clip(0, I - 1)

    bin_codes = np.array([bin_vec(vecs[:, s]) for s in range(S)]).T  # (n, S)

    # Each unique combination of bin codes → one community
    _, labels = np.unique(bin_codes, axis=0, return_inverse=True)

    communities = [
        frozenset(nodes[i] for i in range(n) if labels[i] == c)
        for c in range(labels.max() + 1)
    ]
    return [c for c in communities if c]


def run_spectral_communities(traffic_pd, dist_edges_pd, traffic_kpi_id, distance_kpi_id):
    """
    Run SCG on:
      - traffic_pd: per (time_id, mode_id) slice + aggregate
      - dist_edges_pd: 1/d edges, aggregate only
    Returns (fact_df, dim_df).
    """
    fact_rows, dim_rows = [], []

    # ── Traffic: per time slice ──────────────────────────────────────────────
    for (time_id, mode_id), grp in traffic_pd.groupby(["time_id", "mode_id"]):
        G = _build_graph(grp)
        if G is None or G.number_of_nodes() < 2:
            continue
        communities = _spectral_cg_detect(G)
        # SCG has no modularity objective; store NaN (NULL in warehouse)
        for cid, node_set in enumerate(communities):
            for node in node_set:
                fact_rows.append({"station_id": int(node), "time_id": int(time_id),
                                  "mode_id": int(mode_id), "kpi_id": int(traffic_kpi_id),
                                  "method": METHOD, "community_id": cid, "modularity": None})
            dim_rows.append({"community_id": cid, "mode_id": int(mode_id),
                             "kpi_id": int(traffic_kpi_id), "time_id": int(time_id),
                             "method": METHOD, "size": len(node_set), "modularity": None,
                             "color": COMMUNITY_COLORS[cid % len(COMMUNITY_COLORS)]})

    # ── Traffic: aggregate ───────────────────────────────────────────────────
    agg = (
        traffic_pd
        .groupby(["origin_station_id", "dest_station_id", "mode_id"])["value"]
        .sum().reset_index()
    )
    for mode_id, grp in agg.groupby("mode_id"):
        G = _build_graph(grp)
        if G is None or G.number_of_nodes() < 2:
            continue
        communities = _spectral_cg_detect(G)
        for cid, node_set in enumerate(communities):
            for node in node_set:
                fact_rows.append({"station_id": int(node), "time_id": None,
                                  "mode_id": int(mode_id), "kpi_id": int(traffic_kpi_id),
                                  "method": METHOD, "community_id": cid, "modularity": None})
            dim_rows.append({"community_id": cid, "mode_id": int(mode_id),
                             "kpi_id": int(traffic_kpi_id), "time_id": None,
                             "method": METHOD, "size": len(node_set), "modularity": None,
                             "color": COMMUNITY_COLORS[cid % len(COMMUNITY_COLORS)]})

    # ── Inverse distance 1/d: aggregate only ────────────────────────────────
    if dist_edges_pd is not None and not dist_edges_pd.empty:
        for mode_id, grp in dist_edges_pd.groupby("mode_id"):
            G = _build_graph(grp)
            if G is None or G.number_of_nodes() < 2:
                continue
            communities = _spectral_cg_detect(G)
            for cid, node_set in enumerate(communities):
                for node in node_set:
                    fact_rows.append({"station_id": int(node), "time_id": None,
                                      "mode_id": int(mode_id), "kpi_id": int(distance_kpi_id),
                                      "method": METHOD, "community_id": cid, "modularity": None})
                dim_rows.append({"community_id": cid, "mode_id": int(mode_id),
                                 "kpi_id": int(distance_kpi_id), "time_id": None,
                                 "method": METHOD, "size": len(node_set), "modularity": None,
                                 "color": COMMUNITY_COLORS[cid % len(COMMUNITY_COLORS)]})

    return pd.DataFrame(fact_rows), pd.DataFrame(dim_rows)


def _haversine_km(lat1, lon1, lat2, lon2):
    R = 6371.0
    lat1, lon1, lat2, lon2 = map(radians, [lat1, lon1, lat2, lon2])
    a = sin((lat2 - lat1) / 2) ** 2 + cos(lat1) * cos(lat2) * sin((lon2 - lon1) / 2) ** 2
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
                "value":             round(1.0 / d, 6),
            })
dist_edges_pd = pd.DataFrame(_dist_rows)
print(f"Traffic edges on driver: {len(traffic_pd):,}")
print(f"1/d distance edges: {len(dist_edges_pd):,}")

print("Running Spectral Coarse-Graining community detection...")
fact_pd, dim_pd = run_spectral_communities(traffic_pd, dist_edges_pd, traffic_kpi_id, distance_kpi_id)
print(f"\nDone. fact rows: {len(fact_pd):,}  dim rows: {len(dim_pd):,}")
if not fact_pd.empty:
    print(fact_pd.groupby("kpi_id").size().rename("stations").to_string())

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

# ── Cell 3: Append to staging tables (mode=append — coexists with Louvain rows) ─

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

# Append mode: SCG rows join the Louvain rows already in staging.
# Run compute_communities first, then run this notebook, then run community_load.sql.
spark.createDataFrame(fact_pd, schema=fact_schema) \
    .write.format("delta").mode("append") \
    .saveAsTable("fact_station_community_staging")
n = spark.table("fact_station_community_staging").count()
print(f"fact_station_community_staging total: {n:,} rows (Louvain + Spectral).")

spark.createDataFrame(dim_pd, schema=dim_schema) \
    .write.format("delta").mode("append") \
    .saveAsTable("dim_community_staging")
n = spark.table("dim_community_staging").count()
print(f"dim_community_staging total: {n:,} rows (Louvain + Spectral).")

print("\nNext step: run community_load.sql in the Warehouse SQL Editor.")

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
