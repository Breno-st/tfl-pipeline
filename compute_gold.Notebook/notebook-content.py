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

# compute_gold — edge KPIs, backbones and communities for NUMBAT datasets (2020 onwards)
# ---------------------------------------------------------------------------------------
# Inputs: transit_wh tfl tables (read as Delta from OneLake): Fact_LinkLoad, Dim_EdgeDataset
#         Files/code/gold.py  (tfl-fabric/pipeline/gold.py — all the logic, runs on the driver)
# mode = "compute": writes stg_gold_{edge_kpi, ranking, community, station_community, dendrogram}
#        (overwritten each run, all requested datasets, keyed by dataset_id).
#        Then, in the Warehouse:  EXEC tfl.usp_load_gold 'nbt20';  (once per dataset)
# mode = "communities19": recomputes the nbt19 communities only (same seed-42 procedure) into stg_c19_*, with RAW passenger
#        weights from Files/loads19/link_load_nbt19.parquet (scripts/build_loads19.py).
# Community weights are RAW counts (passengers / trains summed over lines), never the normalised KPI or a significance.
# mode = "service19": nbt19 Service perspective only (kpi_id 7, from Files/service19/link_freq_nbt19.parquet) into stg_s19_*.
# mode = "service": the Service perspective (kpi_id 7) of the 2020+ datasets, from Files/service/link_freq_<ds>.parquet
#        (scripts/build_freq.py) on each dataset's own edges, into stg_svc_* (all requested datasets, keyed by dataset_id).
#        Then, in the Warehouse:  EXEC tfl.usp_load_service 'nbt20';  (once per dataset; touches only kpi_id = 7).
# mode = "disparity": design decision 2 outgoing Disparity of Demand (kpi 4, original passengers) and Service (kpi 7, original scheduled
#        frequency) for the 2020+ datasets into stg_disp_edge_disparity (product_version outgoing-v1). Then, in the Warehouse:
#        EXEC tfl.usp_load_disparity 'nbt20', 'outgoing-v1';  (sql/v2/15_disparity_outgoing.sql; table tfl.Fact_EdgeDisparity).
# mode = "disparity19": the same corrected product for 2019 (raw summed passenger flow, accepted 2019 edge set), a separate
#        versioned product; the frozen legacy nbt19 tfl.Fact_EdgeRanking is never touched.
# Current generation (modes compute / service19 / service) no longer computes the LEGACY Disparity: tfl.Fact_EdgeRanking.alpha and
# alpha_rnk stay NULL (GloSS and the Raw ranking are unchanged). Legacy Disparity exists only in the frozen nbt19 rows and in mode "parity".
# mode = "crosslayer": review note 3 cross-layer analytics (pipeline/crosslayer.py) for any dataset incl. nbt19, READ-ONLY on the sources
#        (tfl.Fact_EdgeDisparity outgoing-v1, Fact_StationCommunity, Fact_Community, Dim_KPI) into stg_cl_{alignment, leakage, rank_gap}.
#        Then, in the Warehouse:  EXEC tfl.usp_load_crosslayer 'nbt19', 'outgoing-v1';  (sql/v2/16_crosslayer.sql; one dataset per run,
#        the staging is overwritten each run). Raw / Disparity Kendall tau-b, Structure-Demand-Service NMI, leakage, rank gaps.
# mode = "corridor": review note 4 corridor indicators (pipeline/corridor.py): passengers per scheduled train PROXY, passenger-km per hour, scheduled speed where a segment
#        time exists; READ-ONLY on tfl.Fact_EdgeDisparity / Dim_EdgeDataset / Fact_LineEdge / Dim_Slot, into stg_cor_corridor. Then, in the Warehouse:
#        EXEC tfl.usp_load_corridor 'nbt19';  (sql/v2/17_disruption.sql; one dataset per run, the staging is overwritten each run).
# mode = "disruption": review note 4 edge-closure consequence model (pipeline/disruption.py, closure-v1) from tfl.Fact_OD_Demand + Fact_LineEdge + Dim_EdgeDataset (nbt19 only:
#        no OD and no segment time exist for 2020+; the mode stops with INPUT_MISSING there), both impedance versions, into stg_dis_consequence. Then:
#        EXEC tfl.usp_load_disruption 'nbt19', 'closure-v1';
# mode = "line_edge19": post-review note 4 Northern line recovery: stages the 'north' rows of the corrected Files/dimensions/dim_line_edge.parquet (1,028 rows, 102 Northern) into
#        stg_ne_line_edge. Then, in the Warehouse:  EXEC tfl.usp_load_northern_line_edge_nbt19 102;  (sql/v2/18_northern_line_edge_nbt19.sql; additive, idempotent).
# mode = "parity": recomputes the 2019 backbones/communities from the migrated nbt19 inputs and
#        compares them with the migrated nbt19 outputs (report only, writes nothing to tfl).
# Log: Files/logs/compute_gold.log. 2019 is frozen legacy and is never loaded from here.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# PARAMETERS CELL ********************

datasets = "nbt20,nbt21,nbt22,nbt23,nbt24,nbt25"
mode = "compute"
gloss_rank_policy = False      # True: stage the GloSS policy B rank (gold.gloss_rank) in stg_*_ranking.gloss_alpha_rnk; load it with @gloss_rank_source = 'python'. Not for nbt19.

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }

# CELL ********************

import sys
import time
import traceback

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

WS = "<workspace-id>"
WH = "<warehouse-id>"          # transit_wh
LOG = "Files/logs/compute_gold.log"
log_lines = []


def log(msg):
    print(msg)
    log_lines.append(str(msg))
    notebookutils.fs.put(LOG, "\n".join(log_lines), True)


def wh(table, ids):
    path = f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/{WH}/Tables/tfl/{table}"
    return spark.read.format("delta").load(path).where(F.col("dataset_id").isin(ids))


try:
    import networkx  # noqa: F401
except ImportError:      # not in the Fabric Spark runtime; driver-only use, so a driver install is enough
    import subprocess
    subprocess.run([sys.executable, "-m", "pip", "install", "-q", "networkx"], check=True)
sys.path.insert(0, "/lakehouse/default/Files/code")
import gold  # noqa: E402

SCHEMAS = {   # column → Spark type for the staging tables (warehouse column names)
    "edge_kpi": dict(dataset_id="string", mode_id="int", origin_station_id="string", dest_station_id="string",
                     day_code="string", slot_id="int", kpi_id="int", value="double"),
    "ranking": dict(dataset_id="string", mode_id="int", origin_station_id="string", dest_station_id="string",
                    day_code="string", slot_id="int", kpi_id="int", kpi_value="double", norm_weight="double",
                    alpha="double", gloss_alpha="double", gloss_alpha_rnk="int"),
    "edge_disparity": dict(dataset_id="string", product_version="string", mode_id="int", origin_station_id="string",
                           dest_station_id="string", day_code="string", slot_id="int", kpi_id="int",
                           weight_original="double", s_out="double", k_out="int", disparity_status="string",
                           disparity_not_testable_reason="string", alpha_out="double",
                           disparity_significance="double", disparity_rank="int"),      # design decision 2 (gold.DISPARITY_PRODUCT_COLS)
    "cl_alignment": dict(dataset_id="string", product_version="string", metric="string", mode_id="int", day_code="string", slot_id="int",
                         value="double", p_value="double", n_left="int", n_right="int", n_common="int", n_left_only="int",
                         n_right_only="int", coverage_left="double", coverage_right="double", diagnostics="string"),   # review note 3
    "cl_leakage": dict(dataset_id="string", product_version="string", partition_layer="string", mode_id="int", day_code="string",
                       slot_id="int", total_passenger_weight="double", included_passenger_weight="double",
                       excluded_passenger_weight="double", crossing_passenger_weight="double", leakage_ratio="double",
                       n_edges="int", n_included_edges="int", n_excluded_edges="int", n_crossing_edges="int",
                       denominator_identical="int"),
    "cl_rank_gap": dict(dataset_id="string", product_version="string", basis="string", mode_id="int", day_code="string", slot_id="int",
                        origin_station_id="string", dest_station_id="string", demand_value="double", service_value="double",
                        demand_rank="int", service_rank="int", rank_gap="int", demand_tie_size="int", service_tie_size="int"),
    "ne_line_edge": dict(dataset_id="string", mode_id="int", origin_station_id="string", dest_station_id="string", line_code="string",
                         distance_km="double", time_min="double", speed_kmh="double"),                                                   # Northern line recovery
    "cor_corridor": dict(dataset_id="string", mode_id="int", day_code="string", slot_id="int", origin_station_id="string", dest_station_id="string",
                         passengers="double", trains="double", period_hours="double", passengers_per_hour="double", trains_per_hour="double",
                         passengers_per_train="double", ppt_status="string", distance_km="double", passenger_km_per_hour="double", time_min="double",
                         speed_kmh="double", speed_status="string"),                                                                      # review note 4
    "dis_consequence": dict(dataset_id="string", model_version="string", impedance_version="string", mode_id="int", origin_station_id="string",
                            dest_station_id="string", day_code="string", slot_id="int", edge_time_source="string", outside_network_od_demand="double",
                            represented_od_demand="double", self_od_demand="double", unreachable_od_demand="double", through_od_volume="double",
                            affected_volume="double", affected_share="double", reroutable_volume="double", disconnected_volume="double",
                            disconnected_share="double", disconnected_share_of_affected="double", mean_delay_min="double",
                            through_reroutable_volume="double", mean_delay_through_min="double", passenger_hours_lost="double",
                            mean_detour_ratio="double", max_delay_min="double", n_affected_od="int", n_disconnected_od="int", n_negative_delta="int"),
    "community": dict(dataset_id="string", mode_id="int", kpi_id="int", method="string", day_code="string",
                      slot_id="int", community_id="int", size="int", modularity="double", color="string"),
    "station_community": dict(dataset_id="string", station_id="string", mode_id="int", kpi_id="int",
                              method="string", day_code="string", slot_id="int", community_id="int",
                              modularity="double"),
    "dendrogram": dict(dataset_id="string", mode_id="int", kpi_id="int", day_code="string", slot_id="int",
                       level="int", comm_a="int", comm_b="int", merge_weight="double", parent_id="int"),
}


def write_staging(name, df, prefix="stg_gold_"):
    """Explicit types; NaN/None → NULL (nullable day_code/slot_id/modularity)."""
    cols = SCHEMAS[name]
    if name == "ranking" and "gloss_alpha_rnk" not in df:
        df = df.assign(gloss_alpha_rnk=np.nan)      # policy B rank not requested: NULL, the SQL load then ranks with DENSE_RANK
    cast = {"int": int, "double": float, "string": str}
    rows = [tuple(None if pd.isna(v) else cast[t](v) for v, t in zip(r, cols.values()))
            for r in df[list(cols)].itertuples(index=False)]
    sdf = spark.createDataFrame(rows, ", ".join(f"{c} {t}" for c, t in cols.items()))
    sdf.write.format("delta").mode("overwrite").option("overwriteSchema", True).saveAsTable(f"{prefix}{name}")
    log(f"{prefix}{name}: {sdf.count():,} rows")


def compute(ids):
    t = time.perf_counter()
    ll = wh("Fact_LinkLoad", ids).groupBy("dataset_id", "mode_id", "origin_station_id", "dest_station_id",
                                         "day_code", "slot_id").agg(F.sum("passengers").alias("passengers")).toPandas()
    edges = wh("Dim_EdgeDataset", ids).select("dataset_id", "mode_id", "origin_station_id", "dest_station_id",
                                              "distance_km").toPandas()
    missing = sorted(set(ids) - set(edges.dataset_id))
    assert not missing, f"no edges in tfl.Dim_EdgeDataset for {missing} — run tfl.usp_load_numbat first"
    log(f"inputs {time.perf_counter() - t:.0f}s: pair loads={len(ll):,} edges={len(edges):,}")
    out = {}
    for ds in ids:
        t = time.perf_counter()
        e = edges[edges.dataset_id == ds]
        ek = gold.edge_kpis(ll[ll.dataset_id == ds], e)
        rk = gold.rankings(ek, e, disparity=None, gloss_rank_policy=gloss_rank_policy)      # design decision 2: no LEGACY Disparity in current generation (see mode=disparity)
        raw = gold.raw_period_weights(ll[ll.dataset_id == ds], e, gold.KPI_TRAFFIC, "passengers")   # community weights: raw
        cm = gold.communities(raw, e)
        for name, df in {"edge_kpi": ek, "ranking": rk, **cm}.items():
            out.setdefault(name, []).append(df)
        log(f"{ds}: edge_kpi={len(ek):,} ranking={len(rk):,} " + " ".join(f"{k}={len(v):,}" for k, v in cm.items())
            + f" ({time.perf_counter() - t:.0f}s)")
    for name, parts in out.items():
        write_staging(name, pd.concat(parts, ignore_index=True))


def parity():
    """nbt19: backbone/community algorithms re-run on the migrated inputs vs the migrated outputs."""
    from sklearn.metrics import normalized_mutual_info_score as nmi
    ids = ["nbt19"]
    ek = wh("Fact_EdgeKpi", ids).where(F.col("kpi_id").isin(4, 5)).toPandas()
    ref = wh("Fact_EdgeRanking", ids).where(F.col("kpi_id").isin(4, 5)).toPandas()
    keys = gold.SLICE + ["origin_station_id", "dest_station_id"]
    bb = ek.assign(kpi_value=ek.value, norm_weight=ek.value)
    got = pd.concat([gold.backbone_slice(g) for _, g in bb.groupby(gold.SLICE, sort=True)], ignore_index=True)
    m = got.merge(ref, on=keys, suffixes=("", "_ref"))
    m["gran"] = np.where(m.slot_id > 100, "qhr", "period")
    m["d_alpha"] = (m.alpha - m.alpha_ref).abs()
    m["d_gloss"] = (m.gloss_alpha - m.gloss_alpha_ref).abs()
    rep = m.groupby(["mode_id", "kpi_id", "gran"]).agg(
        rows=("d_alpha", "size"), max_d_alpha=("d_alpha", "max"), exact_alpha=("d_alpha", lambda s: (s < 1e-9).mean()),
        max_d_gloss=("d_gloss", "max"), exact_gloss=("d_gloss", lambda s: (s < 1e-9).mean()))
    log(f"backbone parity nbt19 (recomputed {len(got):,}, legacy {len(ref):,}, joined {len(m):,}):\n{rep.to_string()}")

    sc = wh("Fact_StationCommunity", ids).where((F.col("method") == "louvain") & (F.col("kpi_id") == 4)
                                                & F.col("slot_id").isNotNull()).toPandas()
    per = ek[(ek.kpi_id == 4) & (ek.slot_id <= 6)]
    scores = []
    for (day, slot, mode_id), g in per.groupby(["day_code", "slot_id", "mode_id"]):
        G = gold._build_graph(g)
        parts = gold._louvain(G)
        new = {s: c for c, nodes in enumerate(parts) for s in nodes}
        old = sc[(sc.day_code == day) & (sc.slot_id == slot) & (sc.mode_id == mode_id)]
        old = dict(zip(old.station_id, old.community_id))
        common = sorted(set(new) & set(old))
        scores.append({"mode_id": mode_id, "nmi": nmi([old[s] for s in common], [new[s] for s in common])})
    s = pd.DataFrame(scores).groupby("mode_id").nmi.agg(["size", "min", "mean"])
    log(f"louvain parity nbt19 (NMI old vs new per slice):\n{s.to_string()}")


def communities19():
    """nbt19: recompute ONLY the communities (Louvain seed 42 + Spectral, all modes, both KPIs, every day/period and the
    aggregates) with the same procedure as 2020+, from the migrated nbt19 inputs. Writes stg_c19_* (never stg_gold_*);
    loaded by tfl.usp_reload_communities_nbt19, which backs up the previous rows first."""
    ids = ["nbt19"]
    e = wh("Dim_EdgeDataset", ids).select("dataset_id", "mode_id", "origin_station_id", "dest_station_id",
                                          "distance_km").toPandas()
    lf = gold.loads_input(pd.read_parquet("/lakehouse/default/Files/loads19/link_load_nbt19.parquet"))
    ek = gold.raw_period_weights(lf, e, gold.KPI_TRAFFIC, "passengers")
    log(f"nbt19 inputs: raw line rows={len(lf):,} traffic period pair rows={len(ek):,} edges={len(e):,}")
    cm = gold.communities(ek, e)
    log("nbt19 communities: " + " ".join(f"{k}={len(v):,}" for k, v in cm.items()))
    for name, df in cm.items():
        write_staging(name, df, prefix="stg_c19_")


def service19():
    """nbt19 Service perspective (trains per directed pair, summed over every line): ONLY kpi 'service' (kpi_id 7), computed
    from scripts/build_freq19.py's parquet (Files/service19/link_freq_nbt19.parquet) on the frozen nbt19 edge set, with the
    same backbone and community procedure as traffic (Louvain seed 42, sorted graphs). Writes stg_s19_* (never stg_gold_*);
    loaded by tfl.usp_load_service_nbt19, which only touches kpi_id = 7."""
    assert not gloss_rank_policy, "gloss_rank_policy is not applied to nbt19 (2019 regeneration is not authorised)"
    ids = ["nbt19"]
    raw = pd.read_parquet("/lakehouse/default/Files/service19/link_freq_nbt19.parquet")
    e = wh("Dim_EdgeDataset", ids).select("dataset_id", "mode_id", "origin_station_id", "dest_station_id",
                                          "distance_km").toPandas()
    lf = gold.service_input(raw)
    key = ["mode_id", "origin_station_id", "dest_station_id"]
    pairs = lf[key].drop_duplicates()
    off = pairs.merge(e[key].drop_duplicates(), on=key, how="left", indicator=True)
    off = off[off["_merge"] == "left_only"]
    log(f"nbt19 service inputs: line rows={len(lf):,} pairs={len(pairs):,} edges={len(e):,}; "
        f"pairs outside the frozen 2019 edge set (ignored)={len(off):,} "
        f"stations touched={len(set(off.origin_station_id) | set(off.dest_station_id))}")
    ek = gold.service_kpis(lf, e)
    rk = gold.service_rankings(ek, disparity=None)                                           # design decision 2: no LEGACY Disparity
    raw_w = gold.raw_period_weights(lf, e, gold.KPI_SERVICE, "trains")                       # community weights: raw trains
    cm = gold.communities(raw_w, e, kpi_id=gold.KPI_SERVICE, distance=False)
    log(f"nbt19 service: edge_kpi={len(ek):,} ranking={len(rk):,} " + " ".join(f"{k}={len(v):,}" for k, v in cm.items()))
    for name, df in {"edge_kpi": ek, "ranking": rk, **cm}.items():
        write_staging(name, df, prefix="stg_s19_")


def service(ids):
    """2020+ Service perspective (trains per directed pair, summed over every line): ONLY kpi 'service' (kpi_id 7), same
    backbone and community procedure as traffic (Louvain seed 42, sorted graphs, RAW trains as community weights). Writes
    stg_svc_* (never stg_gold_*); loaded by tfl.usp_load_service, which only touches kpi_id = 7."""
    edges = wh("Dim_EdgeDataset", ids).select("dataset_id", "mode_id", "origin_station_id", "dest_station_id",
                                              "distance_km").toPandas()
    out = {}
    for ds in ids:
        t = time.perf_counter()
        raw = pd.read_parquet(f"/lakehouse/default/Files/service/link_freq_{ds}.parquet")
        e = edges[edges.dataset_id == ds]
        assert len(e), f"no edges in tfl.Dim_EdgeDataset for {ds} — run tfl.usp_load_numbat first"
        lf = gold.service_input(raw)
        key = ["mode_id", "origin_station_id", "dest_station_id"]
        pairs = lf[key].drop_duplicates()
        off = pairs.merge(e[key].drop_duplicates(), on=key, how="left", indicator=True)
        off = int((off["_merge"] == "left_only").sum())
        assert off == 0, f"{ds}: {off} service pair(s) outside the dataset's edges (the Service graph must use the same edges)"
        ek = gold.service_kpis(lf, e)
        rk = gold.service_rankings(ek, disparity=None, gloss_rank_policy=gloss_rank_policy)    # design decision 2: no LEGACY Disparity
        raw_w = gold.raw_period_weights(lf, e, gold.KPI_SERVICE, "trains")                   # community weights: raw trains
        cm = gold.communities(raw_w, e, kpi_id=gold.KPI_SERVICE, distance=False)
        for name, df in {"edge_kpi": ek, "ranking": rk, **cm}.items():
            out.setdefault(name, []).append(df)
        log(f"{ds} service: line rows={len(lf):,} pairs={len(pairs):,} edges={len(e):,} edge_kpi={len(ek):,} "
            f"ranking={len(rk):,} " + " ".join(f"{k}={len(v):,}" for k, v in cm.items()) + f" ({time.perf_counter() - t:.0f}s)")
    for name, parts in out.items():
        write_staging(name, pd.concat(parts, ignore_index=True), prefix="stg_svc_")


def disparity(ids):
    """design decision 2 outgoing Disparity of the CURRENT generation (2020+): Demand (kpi 4) from the ORIGINAL passenger flow of
    tfl.Fact_LinkLoad and Service (kpi 7) from the ORIGINAL scheduled frequency (Files/service/link_freq_<ds>.parquet), never from the
    min-max normalised KPI. Per analytical family (dataset, mode, kpi, day, slot) the corrected statistic, status (TESTABLE /
    NOT_TESTABLE), significance = 1 - alpha_out and the TESTABLE-only rank (gold.disparity_demand / disparity_service). Writes
    stg_disp_edge_disparity only (never stg_gold_*); loaded by tfl.usp_load_disparity (sql/v2/15_disparity_outgoing.sql) into the
    separate, versioned tfl.Fact_EdgeDisparity. The legacy alpha of tfl.Fact_EdgeRanking is not touched by this mode."""
    assert "nbt19" not in ids, "nbt19 has its own mode (disparity19)"
    ll = wh("Fact_LinkLoad", ids).groupBy("dataset_id", "mode_id", "origin_station_id", "dest_station_id",
                                         "day_code", "slot_id").agg(F.sum("passengers").alias("passengers")).toPandas()
    edges = wh("Dim_EdgeDataset", ids).select("dataset_id", "mode_id", "origin_station_id", "dest_station_id",
                                              "distance_km").toPandas()
    parts = []
    for ds in ids:
        t = time.perf_counter()
        e = edges[edges.dataset_id == ds]
        assert len(e), f"no edges in tfl.Dim_EdgeDataset for {ds} — run tfl.usp_load_numbat first"
        dem = gold.disparity_demand(ll[ll.dataset_id == ds], e)
        lf = gold.service_input(pd.read_parquet(f"/lakehouse/default/Files/service/link_freq_{ds}.parquet"))
        srv = gold.disparity_service(lf, e)
        parts += [dem, srv]
        for name, d in (("demand", dem), ("service", srv)):
            log(f"{ds} {name}: rows={len(d):,} TESTABLE={int((d.disparity_status == 'TESTABLE').sum()):,} "
                f"NOT_TESTABLE={int((d.disparity_status == 'NOT_TESTABLE').sum()):,}")
        log(f"{ds} disparity ({time.perf_counter() - t:.0f}s)")
    write_staging("edge_disparity", pd.concat(parts, ignore_index=True), prefix="stg_disp_")


def disparity19():
    """Corrected-methodology nbt19 product (owner decision 1): the SAME design decision 2 outgoing Disparity for 2019, from the RAW SUMMED
    passenger flow (Files/loads19/link_load_nbt19.parquet, every line summed) and the original scheduled frequency
    (Files/service19/link_freq_nbt19.parquet) on the accepted 2019 edge set (tfl.Dim_EdgeDataset). Writes stg_disp_edge_disparity
    with product_version 'outgoing-v1'; loaded into tfl.Fact_EdgeDisparity, a table of its own: the frozen legacy
    tfl.Fact_EdgeRanking of nbt19 and bt-bck/regression/baseline_2019 are never read or written here."""
    ids = ["nbt19"]
    e = wh("Dim_EdgeDataset", ids).select("dataset_id", "mode_id", "origin_station_id", "dest_station_id",
                                          "distance_km").toPandas()
    assert len(e), "no edges in tfl.Dim_EdgeDataset for nbt19"
    lf = gold.loads_input(pd.read_parquet("/lakehouse/default/Files/loads19/link_load_nbt19.parquet"))
    dem = gold.disparity_demand(lf, e)
    sv = gold.service_input(pd.read_parquet("/lakehouse/default/Files/service19/link_freq_nbt19.parquet"))
    srv = gold.disparity_service(sv, e)
    for name, d in (("demand", dem), ("service", srv)):
        log(f"nbt19 {name}: rows={len(d):,} TESTABLE={int((d.disparity_status == 'TESTABLE').sum()):,} "
            f"NOT_TESTABLE={int((d.disparity_status == 'NOT_TESTABLE').sum()):,}")
    write_staging("edge_disparity", pd.concat([dem, srv], ignore_index=True), prefix="stg_disp_")


def crosslayer(ids):
    """review note 3 cross-layer analytics of Structure, Demand and Service (pipeline/crosslayer.py). Read-only on the sources; writes stg_cl_*
    only; loaded by tfl.usp_load_crosslayer (sql/v2/16_crosslayer.sql). Works for every dataset, nbt19 included: it reads the corrected
    outgoing-v1 Disparity table (original weights) and the primary Louvain partitions, never the frozen legacy Raw / GloSS rows."""
    import crosslayer as cross
    kp = spark.read.format("delta").load(f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/{WH}/Tables/tfl/Dim_KPI").toPandas()
    kn = dict(zip(kp.kpi_id, kp.kpi))
    out = {"alignment": [], "leakage": [], "rank_gap": []}
    for ds in ids:
        t = time.perf_counter()
        disp = wh("Fact_EdgeDisparity", [ds]).toPandas()
        assert len(disp), f"no corrected Disparity for {ds} - run mode=disparity / disparity19 and EXEC tfl.usp_load_disparity first"
        sc, cm = wh("Fact_StationCommunity", [ds]).toPandas(), wh("Fact_Community", [ds]).toPandas()
        res = cross.build(disp, sc, cm, kn, ds)
        for k, v in res.items():
            out[k].append(v)
        log(f"{ds} crosslayer: " + " ".join(f"{k}={len(v):,}" for k, v in res.items()) + f" ({time.perf_counter() - t:.0f}s)")
    for name, parts in out.items():
        write_staging(f"cl_{name}", pd.concat(parts, ignore_index=True), prefix="stg_")


def line_edge19():
    """Northern line recovery (frozen nbt19): the 'north' rows of the CORRECTED dim_line_edge.parquet (src/10_edge_dim_to_parquet.py reads northen.txt) in the warehouse
    contract of tfl.Fact_LineEdge (line_code 'NOR', station ids = NaPTAN ids, the legacy naptanid is the tfl station_id). Writes stg_ne_line_edge only."""
    d = pd.read_parquet("/lakehouse/default/Files/dimensions/dim_line_edge.parquet")
    n = d[d.line == "north"]
    assert len(d) == 1028 and len(n) == 102, f"unexpected dimension: {len(d)} rows, {len(n)} Northern (expected 1,028 and 102) - upload the corrected parquet first"
    stg = pd.DataFrame({"dataset_id": "nbt19", "mode_id": 3, "origin_station_id": n.origin_naptanid.values, "dest_station_id": n.dest_naptanid.values, "line_code": "NOR",
                        "distance_km": n.distance.values, "time_min": n.time.values, "speed_kmh": n.speed.values})
    log(f"nbt19 Northern line-edges: {len(stg)} (distance {stg.distance_km.min():.3f}-{stg.distance_km.max():.3f} km, time {stg.time_min.min():.0f}-{stg.time_min.max():.0f} min)")
    write_staging("ne_line_edge", stg, prefix="stg_")


def _table(name):
    return spark.read.format("delta").load(f"abfss://{WS}@onelake.dfs.fabric.microsoft.com/{WH}/Tables/tfl/{name}")


def corridor(ids):
    """review note 4 corridor indicators (pipeline/corridor.py). Read-only on the sources; writes stg_cor_corridor only (loaded by tfl.usp_load_corridor)."""
    import corridor as cor
    slots = _table("Dim_Slot").toPandas()
    out = []
    for ds in ids:
        t = time.perf_counter()
        disp = wh("Fact_EdgeDisparity", [ds]).toPandas()
        assert len(disp), f"no corrected Disparity for {ds} - run mode=disparity / disparity19 and EXEC tfl.usp_load_disparity first"
        edges = wh("Dim_EdgeDataset", [ds]).select("mode_id", "origin_station_id", "dest_station_id", "distance_km").toPandas()
        le = wh("Fact_LineEdge", [ds]).select("mode_id", "origin_station_id", "dest_station_id", "line_code", "time_min").toPandas()
        c = cor.corridor_indicators(disp, edges, slots, ds, le if len(le) and (le.time_min > 0).any() else None)
        out.append(c)
        log(f"{ds} corridor: rows={len(c):,} speed OK={int((c.speed_status == 'OK').sum()):,} service inconsistent={int((c.ppt_status != 'OK').sum()):,} ({time.perf_counter() - t:.0f}s)")
    write_staging("cor_corridor", pd.concat(out, ignore_index=True), prefix="stg_")


def disruption(ids):
    """review note 4 edge-closure consequence model (pipeline/disruption.py). INPUT_MISSING without an authoritative OD matrix and scheduled segment times (2020+)."""
    import disruption as dis
    stations = _table("Dim_Station").select("station_id", "lat", "lon").toPandas()
    out = []
    for ds in ids:
        t = time.perf_counter()
        od = wh("Fact_OD_Demand", [ds]).toPandas()
        le = wh("Fact_LineEdge", [ds]).select("mode_id", "origin_station_id", "dest_station_id", "line_code", "time_min").toPandas()
        assert len(od) and len(le) and (le.time_min > 0).any(), f"INPUT_MISSING: {ds} has no OD matrix / scheduled segment times (OD rows {len(od):,}, timed segments {int((le.time_min > 0).sum()) if len(le) else 0})"
        edges = wh("Dim_EdgeDataset", [ds]).select("mode_id", "origin_station_id", "dest_station_id", "distance_km").toPandas()
        untimed = sum(len(dis.build_network(edges, le, m, impute=False, stations=stations)[1]) for m in dis.OD_MODE.values())
        variants = [(False, dis.IMPEDANCE_SCHEDULED)] + ([(True, dis.IMPEDANCE_IMPUTED)] if untimed else [])       # the imputed-time sensitivity exists only while edges lack a scheduled time
        log(f"{ds}: untimed edges after the recovery = {untimed}; impedance versions: {[v[1] for v in variants]}")
        for impute, imp in variants:
            for od_mode, mode_id in dis.OD_MODE.items():
                net, dropped = dis.build_network(edges, le, mode_id, impute=impute, stations=stations)
                fam, Q, o = dis.od_matrices(net, od[od.od_mode == od_mode])
                r = dis.closure_table(net, fam, Q, ds, mode_id, outside=o["outside_by_family"], impedance=imp)
                out.append(r)
                log(f"{ds} {od_mode} [{imp}]: stations={net.n} edges={len(net.w)} untimed={len(dropped)} imputed={int((net.time_source == 'IMPUTED').sum())} rows={len(r):,}")
        log(f"{ds} disruption ({time.perf_counter() - t:.0f}s)")
    write_staging("dis_consequence", pd.concat(out, ignore_index=True), prefix="stg_")


try:
    ids = [d.strip() for d in datasets.split(",") if d.strip()]
    import networkx
    log(f"mode={mode} datasets={ids} pandas={pd.__version__} numpy={np.__version__} networkx={networkx.__version__}")
    if mode == "parity":
        parity()
    elif mode == "communities19":
        communities19()
    elif mode == "service19":
        service19()
    elif mode == "disparity":
        disparity(ids)
    elif mode == "disparity19":
        disparity19()
    elif mode == "crosslayer":
        crosslayer(ids)
    elif mode == "line_edge19":
        line_edge19()
    elif mode == "corridor":
        corridor(ids)
    elif mode == "disruption":
        disruption(ids)
    elif mode == "service":
        assert "nbt19" not in ids, "nbt19 has its own mode (service19)"
        service(ids)
    else:
        assert "nbt19" not in ids, "nbt19 is frozen legacy — use mode=parity"
        compute(ids)
    log("DONE")
except Exception:
    log(traceback.format_exc())
    raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "synapse_pyspark"
# META }
