"""Cross-layer static export (Increment 2): Structure / Demand / Service alignment, boundary leakage and Raw / Disparity Demand-Service
Kendall tau-b as NEW per-dataset JSON files. Pure pandas, NO recalculation: it only re-shapes the frozen CURRENT_POST_RECOVERY products of
`pipeline/crosslayer.py` (warehouse `tfl.Fact_CrossLayerAlignment`, `tfl.Fact_CommunityLeakage`; the frozen Analysis Pack carries them as
`crosslayer/alignment.csv`, `community_alignment.csv`, `leakage.csv`, hash-listed in its MANIFEST.csv).

The input frames use the column names of the Analysis Pack CSVs (the warehouse tables flattened by `scripts/build_analysis_pack.py`).

Files (under <root>/<dataset_id>/, additive: no existing file, route or schema is touched; NOT listed in `requests()`/`path()` of export.py):
  crosslayer-edge-rank.json   Raw and outgoing-v1 Disparity Demand-Service Kendall tau-b, one row per family (mode, day, period)
  crosslayer-community.json   NMI between the Structure, Demand and Service Louvain partitions, with the common-station population,
                              community counts / sizes, modularity, reassignment and coverage; per pair and family (+ the dataset aggregate)
  crosslayer-leakage.json     boundary leakage of the three partitions side by side, per family, with denominators, coverage and the
                              equal-denominator flag

Every file is `{"meta": {...}, "columns": [...], "rows": [[...]]}`: columns + positional rows (compact). null = undefined / not applicable,
NEVER zero; the reason is carried by `status` / `undefined_reason`. Nothing is imputed.
"""
from __future__ import annotations

import json
import math

import numpy as np
import pandas as pd

SCHEMA_VERSION = 1
PRODUCT_VERSION = "outgoing-v1"
PRODUCT_STATE = "CURRENT_POST_RECOVERY"
PERIODS = ["Morning", "AM Peak", "Midday", "PM Peak", "Evening", "Late"]
MODES = ["tube", "overground", "dlr"]
LAYERS = ["structure", "demand", "service"]
PAIR_KEY = {"NMI_STRUCTURE_DEMAND": "structure_demand", "NMI_STRUCTURE_SERVICE": "structure_service", "NMI_DEMAND_SERVICE": "demand_service"}
FILES = {"edge_rank": "crosslayer-edge-rank.json", "community": "crosslayer-community.json", "leakage": "crosslayer-leakage.json"}

COMMON_NOTES = {
    "null_semantics": "null = the statistic is undefined or does not apply (reason in `status` / `undefined_reason`); it is never zero and never imputed",
    "layers": {"structure": "geometry, weight 1/distance (spatial proximity, not capacity or infrastructure quality)",
               "demand": "model-assigned NUMBAT passenger link loads (represented use, not latent demand)",
               "service": "scheduled frequency (service intensity, not capacity, occupancy or crowding)"},
    "directed": "directed edges as stored; reciprocal edges are separate; nothing is symmetrised",
    "temporal_scope": "native day codes of the dataset (MTT up to 2021; MON and TWT from 2022); MTT is never mapped to MON or TWT",
    "claim_boundary": "descriptive alignment of the model layers; not service adequacy, capacity, an investment requirement or a causal statement",
}


def _v(x):
    """JSON-safe scalar: NaN / NA -> None, numpy -> python; floats are kept at the precision of the source."""
    if x is None:
        return None
    if isinstance(x, (np.integer,)):
        return int(x)
    if isinstance(x, (np.floating, float)):
        return None if math.isnan(x) else float(x)
    if isinstance(x, (np.bool_,)):
        return bool(x)
    if x is pd.NA or (not isinstance(x, (str, bool, int)) and pd.isna(x)):
        return None
    return x


def _int(x):
    x = _v(x)
    return None if x is None else int(x)


def _period_order(p: str) -> int:
    return PERIODS.index(p) + 1 if p in PERIODS else 0


def _meta(dataset: str, year: int, schema: str, grain: str, population: dict, units: dict, source: dict, days: list, extra: dict | None = None) -> dict:
    m = {"schema": f"tfl.crosslayer.{schema}", "schema_version": SCHEMA_VERSION, "product": "cross-layer", "product_version": PRODUCT_VERSION,
         "product_state": PRODUCT_STATE, "dataset": dataset, "year": int(year), "grain": grain, "modes": MODES, "days": days, "periods": PERIODS,
         "population": population, "units": units, "source": source, **COMMON_NOTES}
    if extra:
        m.update(extra)
    return m


def _source(pack_files: list[str], tables: list[str]) -> dict:
    return {"warehouse_tables": tables, "analysis_pack_files": pack_files, "transformation": "re-shaped only (no recalculation, no rounding, no filtering other than the declared scope)"}


# ── edge-rank alignment (Raw / Disparity Kendall tau-b) ───────────────────────

_TAU_COMMON = ["tau_b", "p_value", "status", "undefined_reason", "n_demand", "n_service", "n_common", "n_demand_only", "n_service_only",
               "coverage_demand", "coverage_service", "demand_tie_groups", "service_tie_groups", "demand_distinct_values", "service_distinct_values"]
_TAU_DISP_ONLY = ["demand_distinct_ranks", "service_distinct_ranks", "demand_positive_not_testable", "service_positive_not_testable"]
_SRC_TAU = {"tau_b": "tau_b", "p_value": "p_value", "status": "status", "undefined_reason": "undefined_reason", "n_demand": "n_demand", "n_service": "n_service",
            "n_common": "n_common", "n_demand_only": "n_demand_only", "n_service_only": "n_service_only", "coverage_demand": "coverage_left",
            "coverage_service": "coverage_right", "demand_tie_groups": "demand_tie_groups", "service_tie_groups": "service_tie_groups",
            "demand_distinct_values": "demand_distinct_values", "service_distinct_values": "service_distinct_values",
            "demand_distinct_ranks": "demand_distinct_ranks", "service_distinct_ranks": "service_distinct_ranks",
            "demand_positive_not_testable": "demand_not_testable_or_absent_in_common", "service_positive_not_testable": "service_not_testable_or_absent_in_common"}


def edge_rank(align: pd.DataFrame, dataset: str) -> dict:
    """Period families (slot 1-6) only: the quarter-hour tau-b families (slots 101-196) are not needed by the story and are deferred."""
    a = align[(align.dataset == dataset) & (align.slot >= 1) & (align.slot <= 6)]
    assert len(a), f"no period alignment rows for {dataset}"
    assert set(a.product_state) == {PRODUCT_STATE} and set(a.product_version) == {PRODUCT_VERSION}
    raw = a[a.metric_name == "RAW_DEMAND_SERVICE_TAU_B"].set_index(["mode", "day", "slot"])
    dis = a[a.metric_name == "DISPARITY_DEMAND_SERVICE_TAU_B"].set_index(["mode", "day", "slot"])
    assert raw.index.is_unique and dis.index.is_unique, "duplicate analytical keys"
    assert set(raw.index) == set(dis.index), "Raw and Disparity families differ"
    cols = ["mode", "day", "slot", "period"] + [f"raw_{c}" for c in _TAU_COMMON] + [f"disparity_{c}" for c in _TAU_COMMON + _TAU_DISP_ONLY]
    ints = {"n_demand", "n_service", "n_common", "n_demand_only", "n_service_only", "demand_tie_groups", "service_tie_groups", "demand_distinct_values",
            "service_distinct_values", "demand_distinct_ranks", "service_distinct_ranks", "demand_positive_not_testable", "service_positive_not_testable"}
    order = sorted(raw.index, key=lambda k: (MODES.index(k[0]), k[1], k[2]))
    rows = []
    for k in order:
        r, d = raw.loc[k], dis.loc[k]
        row = [k[0], k[1], int(k[2]), r["period"]]
        for src, names in ((r, _TAU_COMMON), (d, _TAU_COMMON + _TAU_DISP_ONLY)):
            for c in names:
                x = _v(src[_SRC_TAU[c]])
                row.append(None if x is None else (int(x) if c in ints else x))
        rows.append(row)
    days = sorted({k[1] for k in order})
    meta = _meta(dataset, int(a.year.iloc[0]), "edge-rank/1", "dataset x mode x day x period (slot 1-6)",
                 {"raw": "directed edges with a positive original weight in BOTH Demand and Service (n_common); weights = passengers / scheduled trains summed over lines, never min-max",
                  "disparity": "directed edges TESTABLE in BOTH layers under outgoing-v1 (n_common); n_demand / n_service = TESTABLE edges of each layer; value ranked = disparity_significance = 1 - alpha_out; NOT_TESTABLE edges are absent, never valued",
                  "positive_not_testable": "edges positive in both layers but not TESTABLE in that layer (excluded from the Disparity tau-b, reported)"},
                 {"tau_b": "Kendall tau-b, dimensionless, [-1, 1]", "p_value": "as returned by scipy.stats.kendalltau (variant b); reading = effect and direction", "coverage": "n_common / n_layer, [0, 1]",
                  "counts": "directed edges"},
                 _source(["crosslayer/alignment.csv"], ["tfl.Fact_CrossLayerAlignment"]), days,
                 {"metrics": {"raw": "RAW_DEMAND_SERVICE_TAU_B", "disparity": "DISPARITY_DEMAND_SERVICE_TAU_B"},
                  "status_values": ["DEFINED", "UNDEFINED"],
                  "undefined_reasons": ["FEWER_THAN_2_COMMON_EDGES", "CONSTANT_VARIABLE_ONE_DISTINCT_VALUE"],
                  "ties": "tau-b corrects for ties; *_tie_groups = number of tied groups (>1 member) among the compared values",
                  "disparity_method": "outgoing-v1: directed, outgoing-only, original weights; no endpoint-OR, no alpha threshold, no FDR, no -log10(alpha)"})
    return {"meta": meta, "columns": cols, "rows": rows}


# ── community alignment (NMI) ─────────────────────────────────────────────────

_COMM_COLS = ["nmi", "n_common", "n_left_stations", "n_right_stations", "n_left_only_excluded", "n_right_only_excluded", "coverage_left", "coverage_right",
              "n_communities_left", "n_communities_right", "community_size_min_left", "community_size_median_left", "community_size_max_left",
              "community_size_min_right", "community_size_median_right", "community_size_max_right", "modularity_left", "modularity_right",
              "pct_common_reassigned_left_to_right", "pct_common_reassigned_right_to_left"]
_COMM_INT = {"n_common", "n_left_stations", "n_right_stations", "n_left_only_excluded", "n_right_only_excluded", "n_communities_left", "n_communities_right",
             "community_size_min_left", "community_size_max_left", "community_size_min_right", "community_size_max_right"}


def community(comm: pd.DataFrame, dataset: str) -> dict:
    c = comm[comm.dataset == dataset]
    assert len(c), f"no community alignment rows for {dataset}"
    assert set(c.product_state) == {PRODUCT_STATE} and set(c.product_version) == {PRODUCT_VERSION}
    assert set(c.metric_name) == set(PAIR_KEY), set(c.metric_name)
    key = ["metric_name", "mode", "day", "slot"]
    assert not c.duplicated(key).any(), "duplicate analytical keys"
    cols = ["pair", "left", "right", "mode", "day", "slot", "period"] + _COMM_COLS
    rows = []
    c = c.assign(_p=c.metric_name.map(list(PAIR_KEY).index), _m=c["mode"].map(MODES.index))
    for r in c.sort_values(["_m", "_p", "day", "slot"]).itertuples(index=False):
        d = r._asdict()
        row = [PAIR_KEY[d["metric_name"]], d["layer_left"].lower(), d["layer_right"].lower(), d["mode"], d["day"], int(d["slot"]), d["period"]]
        for k in _COMM_COLS:
            x = _v(d[k])
            row.append(None if x is None else (int(x) if k in _COMM_INT else x))
        rows.append(row)
    days = sorted({d for d in c.day.unique() if d != "ALL"})
    meta = _meta(dataset, int(c.year.iloc[0]), "community/1", "dataset x pair x mode x scope (day ALL / slot 0 = dataset aggregate; day x period families, slot 1-6)",
                 {"stations": "stations assigned in BOTH partitions of the pair (n_common); stations in one partition only are excluded and counted (n_*_only_excluded)",
                  "partitions": "primary Louvain partitions on the ORIGINAL weights (1/distance, passengers, scheduled trains), seed 42, resolution 1; the Structure partition is the dataset aggregate and is reused in every day / period family; labels aligned to the frozen 2019 traffic zoning (labels are never compared across layers: NMI is label-invariant)",
                  "left_right": "left / right = the two layers named by `left` and `right` of the row"},
                 {"nmi": "arithmetic-mean normalised mutual information, [0, 1]", "modularity": "modularity of the layer's own partition on its own weights",
                  "pct_common_reassigned": "label-invariant share of common stations that would change community, percent", "counts": "stations / communities"},
                 _source(["crosslayer/community_alignment.csv"], ["tfl.Fact_CrossLayerAlignment (NMI_*)", "tfl.Fact_Community", "tfl.Fact_StationCommunity"]), days,
                 {"pairs": list(PAIR_KEY.values()), "nmi_reading": "descriptive similarity of partitions, not ground truth, not adequacy; read with the community counts and sizes",
                  "contingency_and_assignments": "not exported here (station -> community assignments per family are deferred)"})
    return {"meta": meta, "columns": cols, "rows": rows}


# ── leakage ───────────────────────────────────────────────────────────────────

_LEAK = ["leakage_ratio", "crossing_passenger_weight", "included_passenger_weight", "excluded_passenger_weight", "total_passenger_weight", "coverage_ratio",
         "n_edges", "n_included_edges", "n_excluded_edges", "n_crossing_edges"]
_LEAK_INT = {"n_edges", "n_included_edges", "n_excluded_edges", "n_crossing_edges"}


def leakage(leak: pd.DataFrame, dataset: str) -> dict:
    l = leak[leak.dataset == dataset]
    assert len(l), f"no leakage rows for {dataset}"
    assert set(l.product_state) == {PRODUCT_STATE} and set(l.product_version) == {PRODUCT_VERSION}
    assert not l.duplicated(["mode", "day", "slot", "layer"]).any(), "duplicate analytical keys"
    l = l.assign(layer=l.layer.str.lower())
    assert set(l.layer) == set(LAYERS)
    cols = ["mode", "day", "slot", "period", "equal_denominator"] + [f"{ly}_{c}" for ly in LAYERS for c in _LEAK + ["denominator_identical"]]
    rows = []
    fam = l.groupby(["mode", "day", "slot"], sort=False)
    keys = sorted(fam.groups, key=lambda k: (MODES.index(k[0]), k[1], k[2]))
    for k in keys:
        g = fam.get_group(k).set_index("layer")
        assert set(g.index) == set(LAYERS), (k, set(g.index))
        flags = [bool(g.loc[ly, "denominator_identical"]) for ly in LAYERS]
        row = [k[0], k[1], int(k[2]), g.period.iloc[0], all(flags)]
        for ly in LAYERS:
            for c in _LEAK:
                x = _v(g.loc[ly, c])
                row.append(None if x is None else (int(x) if c in _LEAK_INT else x))
            row.append(bool(g.loc[ly, "denominator_identical"]))
        rows.append(row)
    days = sorted(l.day.unique())
    meta = _meta(dataset, int(l.year.iloc[0]), "leakage/1", "dataset x mode x day x period (slot 1-6); three partitions per family",
                 {"flow": "RAW directed passenger flow per directed pair (all lines summed, directions never merged) of the family: the same weights the Demand communities are built from, for all three partitions",
                  "included": "edges whose two stations are both assigned in THAT partition; an unassigned endpoint EXCLUDES the edge (counted in n_excluded_edges / excluded_passenger_weight), never counted as crossing",
                  "equal_denominator": "true when the three partitions share one included passenger weight in the family (the only case in which the three leakage ratios are directly comparable)"},
                 {"leakage_ratio": "crossing_passenger_weight / included_passenger_weight, [0, 1]; null when no flow is included (never 0)",
                  "weights": "passengers of the period band (model-assigned NUMBAT link loads)", "coverage_ratio": "included / total passenger weight, [0, 1]", "counts": "directed edges"},
                 _source(["crosslayer/leakage.csv"], ["tfl.Fact_CommunityLeakage"]), days,
                 {"layers": COMMON_NOTES["layers"], "interpretation": "lower leakage does not mean a better partition; Demand is passenger-derived, so its low leakage is not evidence of a better partition (relevance check only)",
                  "layer_order": LAYERS})
    return {"meta": meta, "columns": cols, "rows": rows}


# ── assembly ──────────────────────────────────────────────────────────────────

def build(align: pd.DataFrame, comm: pd.DataFrame, leak: pd.DataFrame, dataset: str) -> dict[str, dict]:
    """{file name: document} of one dataset."""
    return {FILES["edge_rank"]: edge_rank(align, dataset), FILES["community"]: community(comm, dataset), FILES["leakage"]: leakage(leak, dataset)}


def dumps(doc: dict) -> str:
    """Deterministic compact JSON (no NaN, fixed key order, no trailing whitespace)."""
    return json.dumps(doc, separators=(",", ":"), ensure_ascii=False, allow_nan=False) + "\n"


def release_entry(dataset: str, docs: dict[str, dict]) -> dict:
    """The additive manifest entry (`crosslayer`) of a dataset: present only when the files are meant to be visible to the frontend."""
    return {"schema_version": SCHEMA_VERSION, "product_version": PRODUCT_VERSION, "product_state": PRODUCT_STATE,
            "files": {k: len(v["rows"]) for k, v in docs.items()}}
