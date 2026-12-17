"""Cross-layer analytics of Structure, Demand and Service (HO-003). Pure pandas: runs locally on warehouse snapshots
(scripts/build_crosslayer.py) and in compute_gold mode=crosslayer on Fabric; the persisted products are the tables of
sql/v2/16_crosslayer.sql (tfl.Fact_CrossLayerAlignment, tfl.Fact_CommunityLeakage, tfl.Fact_EdgeRankGap).

Layers (INVARIANTS.md, ADR-001 / ADR-002):
  Structure  geometric / spatial layer, weight 1/distance (a proximity quantity, not capacity or infrastructure quality);
             its partition is the kpi 'distance' aggregate of the dataset (Louvain, no day or period).
  Demand     ORIGINAL passenger flow (model-derived NUMBAT quantity); partition = kpi 'traffic' Louvain on original passengers.
  Service    ORIGINAL scheduled frequency (service intensity, NOT capacity / occupancy / crowding); partition = kpi 'service' Louvain.
Sources: tfl.Fact_EdgeDisparity (product_version outgoing-v1) carries the ORIGINAL weight of every positive directed edge of Demand
(kpi 4) and Service (kpi 7) and, for TESTABLE edges, the outgoing Disparity significance and dense rank; tfl.Fact_StationCommunity /
tfl.Fact_Community carry the primary Louvain partitions. Nothing here feeds a Disparity quantity into a partition, and no edge,
station or value is ever imputed: every statistic reports its comparison universe (n_left, n_right, n_common, only-left, only-right,
coverage). A product is NEVER a statement about service adequacy, capacity or investment.
"""
from __future__ import annotations

import json
import math

import numpy as np
import pandas as pd
from scipy import stats
from sklearn.metrics import normalized_mutual_info_score

PRODUCT_VERSION = "outgoing-v1"
KPI_DEMAND, KPI_SERVICE = 4, 7
EDGE = ["mode_id", "origin_station_id", "dest_station_id"]
FAMILY = ["mode_id", "day_code", "slot_id"]
AGG_DAY, AGG_SLOT = "ALL", 0          # the dataset-level aggregate partition (stored with NULL day and slot)
PERIOD_SLOTS = list(range(1, 7))

# metric names of tfl.Fact_CrossLayerAlignment
M_RAW_TAU = "RAW_DEMAND_SERVICE_TAU_B"
M_DISP_TAU = "DISPARITY_DEMAND_SERVICE_TAU_B"
M_NMI = {("STRUCTURE", "DEMAND"): "NMI_STRUCTURE_DEMAND", ("STRUCTURE", "SERVICE"): "NMI_STRUCTURE_SERVICE",
         ("DEMAND", "SERVICE"): "NMI_DEMAND_SERVICE"}
ALIGNMENT_COLS = ["dataset_id", "product_version", "metric", "mode_id", "day_code", "slot_id", "value", "p_value", "n_left", "n_right",
                  "n_common", "n_left_only", "n_right_only", "coverage_left", "coverage_right", "diagnostics"]
LEAKAGE_COLS = ["dataset_id", "product_version", "partition_layer", "mode_id", "day_code", "slot_id", "total_passenger_weight",
                "included_passenger_weight", "excluded_passenger_weight", "crossing_passenger_weight", "leakage_ratio", "n_edges",
                "n_included_edges", "n_excluded_edges", "n_crossing_edges", "denominator_identical"]
RANKGAP_COLS = ["dataset_id", "product_version", "basis", "mode_id", "day_code", "slot_id", "origin_station_id", "dest_station_id",
                "demand_value", "service_value", "demand_rank", "service_rank", "rank_gap", "demand_tie_size", "service_tie_size"]


def _f(x):
    """NULL-safe float (NaN / None -> None)."""
    return None if x is None or (isinstance(x, float) and math.isnan(x)) else float(x)


def tie_groups(x) -> int:
    """number of distinct values that occur more than once (genuine ties)"""
    c = pd.Series(np.asarray(x)).value_counts()
    return int((c > 1).sum())


def kendall_tau_b(a, b):
    """(tau-b, p-value) of two aligned vectors; tau-b corrects for ties in both variables (scipy default variant 'b').
    None when fewer than 2 pairs or a variable is constant."""
    a, b = np.asarray(a, dtype=float), np.asarray(b, dtype=float)
    if len(a) < 2 or np.ptp(a) == 0 or np.ptp(b) == 0:
        return None, None
    r = stats.kendalltau(a, b, variant="b")
    return _f(r.statistic), _f(r.pvalue)


def _universe(n_left: int, n_right: int, n_common: int) -> dict:
    return {"n_left": n_left, "n_right": n_right, "n_common": n_common, "n_left_only": n_left - n_common,
            "n_right_only": n_right - n_common,
            "coverage_left": None if n_left == 0 else n_common / n_left, "coverage_right": None if n_right == 0 else n_common / n_right}


def _split(disp: pd.DataFrame, kpi: int) -> pd.DataFrame:
    d = disp[(disp.kpi_id == kpi) & (disp.product_version == PRODUCT_VERSION)]
    return d[EDGE[:1] + ["day_code", "slot_id", "origin_station_id", "dest_station_id", "weight_original", "disparity_status",
                         "disparity_significance", "disparity_rank"]]


# ── Raw and Disparity Kendall tau-b (Demand vs Service) ───────────────────────

def kendall_alignment(disp: pd.DataFrame, dataset_id: str, slots: str = "all") -> pd.DataFrame:
    """Per family (mode, day, slot): Raw tau-b on the ORIGINAL weights of the directed edges positive in BOTH layers, and Disparity
    tau-b on disparity_significance of the edges TESTABLE in BOTH layers. Edges present in one layer only are reported
    (n_*_only), never filled. slots: 'period' (slot 1-6), 'qhr' (101-196) or 'all'."""
    dem, srv = _split(disp, KPI_DEMAND), _split(disp, KPI_SERVICE)
    if slots == "period":
        dem, srv = dem[dem.slot_id <= 6], srv[srv.slot_id <= 6]
    elif slots == "qhr":
        dem, srv = dem[dem.slot_id > 100], srv[srv.slot_id > 100]
    key = FAMILY + ["origin_station_id", "dest_station_id"]
    m = dem.merge(srv, on=key, how="outer", suffixes=("_d", "_s"), indicator=True)
    out = []
    fams = m[FAMILY].drop_duplicates().sort_values(FAMILY)
    for (mode, day, slot), g in m.groupby(FAMILY, sort=True):
        both = g[g["_merge"] == "both"]
        n_d, n_s, n_c = int(g["_merge"].isin(["both", "left_only"]).sum()), int(g["_merge"].isin(["both", "right_only"]).sum()), len(both)
        tau, p = kendall_tau_b(both.weight_original_d, both.weight_original_s)
        out.append({"dataset_id": dataset_id, "product_version": PRODUCT_VERSION, "metric": M_RAW_TAU, "mode_id": int(mode), "day_code": day,
                    "slot_id": int(slot), "value": tau, "p_value": p, **_universe(n_d, n_s, n_c),
                    "diagnostics": json.dumps({"left": "DEMAND", "right": "SERVICE", "basis": "original weight_original",
                                               "demand_tie_groups": tie_groups(both.weight_original_d), "service_tie_groups": tie_groups(both.weight_original_s),
                                               "demand_distinct_values": int(both.weight_original_d.nunique()), "service_distinct_values": int(both.weight_original_s.nunique())})})
        td = g[g.disparity_status_d == "TESTABLE"]; ts = g[g.disparity_status_s == "TESTABLE"]
        tb = g[(g.disparity_status_d == "TESTABLE") & (g.disparity_status_s == "TESTABLE")]
        tau, p = kendall_tau_b(tb.disparity_significance_d, tb.disparity_significance_s)
        out.append({"dataset_id": dataset_id, "product_version": PRODUCT_VERSION, "metric": M_DISP_TAU, "mode_id": int(mode), "day_code": day,
                    "slot_id": int(slot), "value": tau, "p_value": p, **_universe(len(td), len(ts), len(tb)),
                    "diagnostics": json.dumps({"left": "DEMAND", "right": "SERVICE", "basis": "disparity_significance, TESTABLE in both layers",
                                               "demand_not_testable_or_absent_in_common": int(((g["_merge"] == "both") & (g.disparity_status_d != "TESTABLE")).sum()),
                                               "service_not_testable_or_absent_in_common": int(((g["_merge"] == "both") & (g.disparity_status_s != "TESTABLE")).sum()),
                                               "demand_distinct_ranks": int(tb.disparity_rank_d.nunique()), "service_distinct_ranks": int(tb.disparity_rank_s.nunique()),
                                               "demand_tie_groups": tie_groups(tb.disparity_significance_d), "service_tie_groups": tie_groups(tb.disparity_significance_s),
                                               "service_distinct_significance": int(tb.disparity_significance_s.nunique())})})
    return pd.DataFrame(out, columns=ALIGNMENT_COLS)


# ── Partitions: NMI with companion diagnostics ───────────────────────────────

def _partitions(sc: pd.DataFrame, cm: pd.DataFrame, kpi_names: dict) -> dict:
    """{(layer, mode_id, day_code, slot_id): ({station: community}, modularity)} of the primary Louvain partitions.
    Structure = kpi 'distance' aggregate; Demand = 'traffic'; Service = 'service'. The aggregate (NULL day and slot) is keyed ALL / 0."""
    layer = {"distance": "STRUCTURE", "traffic": "DEMAND", "service": "SERVICE"}
    s = sc[sc.method == "louvain"].copy()
    s["layer"] = s.kpi_id.map(kpi_names).map(layer)
    s = s[s.layer.notna()]
    s["day"] = s.day_code.fillna(AGG_DAY)
    s["slot"] = s.slot_id.fillna(AGG_SLOT).astype(int)
    c = cm[cm.method == "louvain"].copy()
    c["day"] = c.day_code.fillna(AGG_DAY)
    c["slot"] = c.slot_id.fillna(AGG_SLOT).astype(int)
    mod = c.groupby(["kpi_id", "mode_id", "day", "slot"]).modularity.first().to_dict()
    out = {}
    for (lay, mode, day, slot, kpi), g in s.groupby(["layer", "mode_id", "day", "slot", "kpi_id"]):
        out[(lay, int(mode), day, int(slot))] = (dict(zip(g.station_id, g.community_id.astype(int))), _f(mod.get((kpi, mode, day, slot))))
    return out


def partition_comparison(left: dict, right: dict) -> dict:
    """NMI (arithmetic, as the rest of the project) on the COMMON assigned stations, plus label-invariant companions."""
    common = sorted(set(left) & set(right))
    u = _universe(len(left), len(right), len(common))
    if len(common) < 2:
        return {"nmi": None, **u, "diag": {"reason": "fewer than two common stations"}}
    a, b = [left[s] for s in common], [right[s] for s in common]
    nmi = float(normalized_mutual_info_score(a, b, average_method="arithmetic"))
    ct = pd.crosstab(pd.Series(a, name="l"), pd.Series(b, name="r"))
    ls, rs = ct.sum(axis=1).sort_values(ascending=False), ct.sum(axis=0).sort_values(ascending=False)
    ct = ct.loc[ls.index, rs.index]
    # label-invariant reassignment: stations outside the best-overlap partner of their own community (each direction)
    l2r = 100.0 * (1 - ct.max(axis=1).sum() / len(common))
    r2l = 100.0 * (1 - ct.max(axis=0).sum() / len(common))
    nl, nr = len(set(left.values())), len(set(right.values()))
    diag = {"n_communities_left": nl, "n_communities_right": nr, "community_sizes_left": [int(x) for x in ls.values],
            "community_sizes_right": [int(x) for x in rs.values],
            "n_common_stations_in_left_communities": int(ct.values.sum()),
            "pct_common_stations_reassigned_left_to_right": round(l2r, 4), "pct_common_stations_reassigned_right_to_left": round(r2l, 4),
            "contingency_row_labels_left": [int(x) for x in ct.index], "contingency_col_labels_right": [int(x) for x in ct.columns],
            "contingency": ct.values.astype(int).tolist()}
    return {"nmi": nmi, **u, "diag": diag}


def nmi_alignment(sc: pd.DataFrame, cm: pd.DataFrame, kpi_names: dict, dataset_id: str) -> pd.DataFrame:
    """NMI of Structure<->Demand, Structure<->Service, Demand<->Service per (mode, day, period) and for the dataset aggregate.
    The Structure partition is the dataset aggregate (geometry has no day or period), paired with every Demand / Service partition."""
    P = _partitions(sc, cm, kpi_names)
    fams = sorted({k[1:] for k in P if k[0] in ("DEMAND", "SERVICE")})
    out = []
    for mode, day, slot in fams:
        for (la, lb), name in M_NMI.items():
            ka = (la, mode, AGG_DAY, AGG_SLOT) if la == "STRUCTURE" else (la, mode, day, slot)
            kb = (lb, mode, day, slot)
            if ka not in P or kb not in P:
                continue
            r = partition_comparison(P[ka][0], P[kb][0])
            d = r.pop("diag")
            d.update({"left": la, "right": lb, "modularity_left": P[ka][1], "modularity_right": P[kb][1],
                      "left_partition": f"{la}:{ka[2]}/{ka[3]}", "right_partition": f"{lb}:{kb[2]}/{kb[3]}"})
            out.append({"dataset_id": dataset_id, "product_version": PRODUCT_VERSION, "metric": name, "mode_id": mode, "day_code": day,
                        "slot_id": slot, "value": r["nmi"], "p_value": None,
                        **{k: r[k] for k in ("n_left", "n_right", "n_common", "n_left_only", "n_right_only", "coverage_left", "coverage_right")},
                        "diagnostics": json.dumps(d)})
    return pd.DataFrame(out, columns=ALIGNMENT_COLS)


# ── Demand-weighted boundary leakage ──────────────────────────────────────────

def leakage(disp: pd.DataFrame, sc: pd.DataFrame, cm: pd.DataFrame, kpi_names: dict, dataset_id: str) -> pd.DataFrame:
    """Leakage(C) = passenger flow on directed edges whose endpoints lie in different communities of partition C / passenger flow
    on the edges whose endpoints are both assigned in C. Directed flows exactly as stored (original passengers, never symmetrised).
    Per Demand family (mode, day, period) and for the Structure, Demand and Service partitions of that family; the Structure
    partition is the dataset aggregate. Excluded weight (an endpoint unassigned in C) is reported, never counted as crossing."""
    P = _partitions(sc, cm, kpi_names)
    dem = _split(disp, KPI_DEMAND)
    dem = dem[dem.slot_id <= 6]
    out = []
    for (mode, day, slot), g in dem.groupby(FAMILY, sort=True):
        total, n_edges = float(g.weight_original.sum()), len(g)
        rows, incl_w = [], {}
        for layer in ("STRUCTURE", "DEMAND", "SERVICE"):
            key = (layer, int(mode), AGG_DAY, AGG_SLOT) if layer == "STRUCTURE" else (layer, int(mode), day, int(slot))
            if key not in P:
                continue
            part = P[key][0]
            co = g.origin_station_id.map(part); cd = g.dest_station_id.map(part)
            inc = co.notna() & cd.notna()
            cross = inc & (co != cd)
            iw = float(g.weight_original[inc].sum()); cw = float(g.weight_original[cross].sum())
            incl_w[layer] = iw
            rows.append({"dataset_id": dataset_id, "product_version": PRODUCT_VERSION, "partition_layer": layer, "mode_id": int(mode), "day_code": day,
                         "slot_id": int(slot), "total_passenger_weight": total, "included_passenger_weight": iw, "excluded_passenger_weight": total - iw,
                         "crossing_passenger_weight": cw, "leakage_ratio": None if iw == 0 else cw / iw, "n_edges": n_edges,
                         "n_included_edges": int(inc.sum()), "n_excluded_edges": int((~inc).sum()), "n_crossing_edges": int(cross.sum())})
        same = len(rows) == 3 and len({round(w, 6) for w in incl_w.values()}) == 1
        for r in rows:
            r["denominator_identical"] = bool(same)
        out += rows
    return pd.DataFrame(out, columns=LEAKAGE_COLS)


# ── Demand-Service rank-gap diagnostics ──────────────────────────────────────

def rank_gaps(disp: pd.DataFrame, dataset_id: str) -> pd.DataFrame:
    """Edge-level diagnostics on the directed edges common to both layers, per (mode, day, period).
    RAW: dense rank of the ORIGINAL weight (1 = largest) within each layer's own positive population of the family; tie sizes kept.
    DISPARITY: the stored outgoing-v1 dense rank (1 = strongest local relevance), TESTABLE edges of BOTH layers only; the value is
    disparity_significance. rank_gap = service_rank - demand_rank (positive: the edge ranks weaker in Service than in Demand).
    A gap is a candidate for service-planning review only: frequency is not capacity, so it is no statement of adequacy."""
    dem, srv = _split(disp, KPI_DEMAND), _split(disp, KPI_SERVICE)
    dem, srv = dem[dem.slot_id <= 6].copy(), srv[srv.slot_id <= 6].copy()
    key = FAMILY + ["origin_station_id", "dest_station_id"]
    for d in (dem, srv):
        d["rk"] = d.groupby(FAMILY).weight_original.rank(method="dense", ascending=False).astype(int)
        d["ties"] = d.groupby(FAMILY + ["weight_original"]).weight_original.transform("size").astype(int)
        d["dties"] = d.groupby(FAMILY + ["disparity_rank"])["disparity_rank"].transform("size")      # NaN for non-TESTABLE edges
    m = dem.merge(srv, on=key, how="inner", suffixes=("_d", "_s"))
    raw = pd.DataFrame({"dataset_id": dataset_id, "product_version": PRODUCT_VERSION, "basis": "RAW", "mode_id": m.mode_id, "day_code": m.day_code,
                        "slot_id": m.slot_id, "origin_station_id": m.origin_station_id, "dest_station_id": m.dest_station_id,
                        "demand_value": m.weight_original_d, "service_value": m.weight_original_s, "demand_rank": m.rk_d, "service_rank": m.rk_s,
                        "rank_gap": m.rk_s - m.rk_d, "demand_tie_size": m.ties_d, "service_tie_size": m.ties_s})
    t = m[(m.disparity_status_d == "TESTABLE") & (m.disparity_status_s == "TESTABLE")].copy()
    disp_ = pd.DataFrame({"dataset_id": dataset_id, "product_version": PRODUCT_VERSION, "basis": "DISPARITY", "mode_id": t.mode_id, "day_code": t.day_code,
                          "slot_id": t.slot_id, "origin_station_id": t.origin_station_id, "dest_station_id": t.dest_station_id,
                          "demand_value": t.disparity_significance_d, "service_value": t.disparity_significance_s,
                          "demand_rank": t.disparity_rank_d.astype(int), "service_rank": t.disparity_rank_s.astype(int),
                          "rank_gap": t.disparity_rank_s.astype(int) - t.disparity_rank_d.astype(int),
                          "demand_tie_size": t.dties_d.astype(int), "service_tie_size": t.dties_s.astype(int)})
    return pd.concat([raw, disp_], ignore_index=True)[RANKGAP_COLS]


def build(disp: pd.DataFrame, sc: pd.DataFrame, cm: pd.DataFrame, kpi_names: dict, dataset_id: str, qhr_tau: bool = True) -> dict:
    """All cross-layer products of one dataset. kpi_names: {kpi_id: name} (Dim_KPI)."""
    tau = kendall_alignment(disp, dataset_id, "all" if qhr_tau else "period")
    nmi = nmi_alignment(sc, cm, kpi_names, dataset_id)
    return {"alignment": pd.concat([tau, nmi], ignore_index=True)[ALIGNMENT_COLS],
            "leakage": leakage(disp, sc, cm, kpi_names, dataset_id), "rank_gap": rank_gaps(disp, dataset_id)}
