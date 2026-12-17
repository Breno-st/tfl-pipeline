"""
Gold layer for NUMBAT datasets 2020 onwards (pure pandas/numpy/networkx/scipy, no Spark) — used by
`compute_gold.Notebook` and runnable locally for tests. 2019 (nbt19) is frozen legacy: its outputs
are migrated, never computed here.

  edge_kpis    Fact_LinkLoad (line level) → Fact_EdgeKpi rows
  rankings     Fact_EdgeKpi + edges → Fact_EdgeRanking rows without ranks (DENSE_RANK is done in SQL)
  communities  → Fact_Community, Fact_StationCommunity, Fact_CommunityDendrogram rows

Rules (INVARIANTS.md, spike/PHASE1_REPORT.md):
  - traffic = passengers summed over every line serving the directed station pair
  - period KPIs (traffic, traffic_distances) min-max normalised per (dataset, mode, day, period);
    every edge of the dataset appears in every (day, period), zero when nothing runs
  - QHR traffic = raw passengers, rows with traffic > 0 only (as the 2019 QHR load)
  - backbone weights: periods = normalised value, QHR = raw passengers, distance = km
    (norm_weight for distance = min-max per mode); every edge is ranked
  - communities: traffic per (day, period) on the normalised values + an aggregate (sum over all
    day × period slices) per mode; 1/distance aggregate per mode. Louvain (seed 42) with a
    dendrogram, and Spectral Coarse-Graining. Graph construction is sorted, so runs are repeatable.
Backbone and community algorithms are copied verbatim from the 2019 notebooks
(compute_backbone_activity / _qhr, compute_communities, compute_spectral_communities); only the
row loops were changed from iterrows to zip (same arithmetic).
"""
from __future__ import annotations

import numpy as np
import pandas as pd

KPI_TRAFFIC, KPI_TRAFFIC_DISTANCES, KPI_DISTANCE = 4, 5, 6      # tfl.Dim_KPI
KPI_SERVICE = 7                                                # trains per directed pair, 2019 only (sql/v2/13)
PERIOD_SLOTS = [1, 2, 3, 4, 5, 6]                              # tfl.Dim_Slot periods; QHR = 101..196
EDGE = ["dataset_id", "mode_id", "origin_station_id", "dest_station_id"]
COMMUNITY_COLORS = [
    "#0019A8", "#E32017", "#FFD300", "#00782A", "#F3A9BB", "#A0A5A9",
    "#9B0056", "#000000", "#00A0E2", "#76D0BD", "#EE7C0E", "#6950A1",
    "#84B817", "#CD8B00", "#E86A10", "#00B2A9",
]
SCG_BINS = 15


# ── Edge KPIs ───────────────────────────────────────────────────────────────

def _minmax(s: pd.Series) -> pd.Series:
    lo, hi = s.min(), s.max()
    return (s - lo) / (hi - lo) if hi > lo else s * 0.0


def edge_kpis(link_loads: pd.DataFrame, edges: pd.DataFrame) -> pd.DataFrame:
    """
    link_loads: dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, passengers
    edges:      dataset_id, mode_id, origin_station_id, dest_station_id, distance_km
    Returns Fact_EdgeKpi rows: EDGE + day_code, slot_id, kpi_id, value.
    """
    slot = ["day_code", "slot_id"]
    raw = link_loads.groupby(EDGE + slot, as_index=False)["passengers"].sum()

    days = link_loads[["dataset_id", "day_code"]].drop_duplicates()
    grid = (edges[EDGE + ["distance_km"]].merge(days, on="dataset_id")
            .merge(pd.DataFrame({"slot_id": PERIOD_SLOTS}), how="cross"))
    per = grid.merge(raw, on=EDGE + slot, how="left")
    per["passengers"] = per["passengers"].fillna(0.0)
    grp = ["dataset_id", "mode_id", "day_code", "slot_id"]
    per["traffic"] = per.groupby(grp)["passengers"].transform(_minmax)
    per["td"] = per["passengers"] * per["distance_km"]
    per["traffic_distances"] = per.groupby(grp)["td"].transform(_minmax)

    qhr = raw[(raw.slot_id >= 101) & (raw.passengers > 0)]
    out = [per[EDGE + slot].assign(kpi_id=KPI_TRAFFIC, value=per["traffic"]),
           per[EDGE + slot].assign(kpi_id=KPI_TRAFFIC_DISTANCES, value=per["traffic_distances"]),
           qhr[EDGE + slot].assign(kpi_id=KPI_TRAFFIC, value=qhr["passengers"])]
    return pd.concat(out, ignore_index=True)


# ── Backbone (Disparity + GloSS) ────────────────────────────────────────────

def disparity_filter(pdf: pd.DataFrame) -> pd.DataFrame:
    """LEGACY (frozen historical reproduction and parity only; NOT the ADR-002 methodology). Current Passenger Demand and
    Service use `disparity_outgoing` / `disparity_outgoing_families` below. Kept because the frozen nbt19 baseline
    (bt-bck/regression/baseline_2019) and its parity check depend on it.
    Serrano, Boguñá & Vespignani (2009). Total degree (in+out), outgoing strength.
    Adds 'alpha' (lower = more significant)."""
    out_deg = pdf.groupby("origin_station_id").size().to_dict()
    in_deg = pdf.groupby("dest_station_id").size().to_dict()
    out_str = pdf.groupby("origin_station_id")["value"].sum().to_dict()

    def integral(x, k):
        return ((1.0 - x) ** k) / ((k - 1.0) * (x - 1.0))

    def alpha(norm_w, k):
        return 1.0 - (k - 1.0) * (integral(norm_w, k) - integral(0.0, k))

    alphas = []
    for i, w in zip(pdf["origin_station_id"], pdf["value"]):
        w = float(w)
        si = float(out_str.get(i, w))
        k = float(out_deg.get(i, 0) + in_deg.get(i, 0))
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


def gloss_filter(pdf: pd.DataFrame) -> pd.DataFrame:
    """Radicchi, Ramasco & Fortunato (2011). Global null model (weights i.i.d. from the empirical
    distribution); out-degree/strength for the origin, in-degree/strength for the destination.
    Adds 'gloss_alpha' (lower = more significant)."""
    weights = pdf["value"].values.astype(float)
    weights = np.where(weights <= 0, 1e-9, weights)
    if len(pdf) < 2:
        pdf = pdf.copy()
        pdf["gloss_alpha"] = 0.0
        return pdf

    out_deg = pdf.groupby("origin_station_id").size().to_dict()
    in_deg = pdf.groupby("dest_station_id").size().to_dict()
    out_str = pdf.groupby("origin_station_id")["value"].sum().to_dict()
    in_str = pdf.groupby("dest_station_id")["value"].sum().to_dict()

    k_max = max(max(out_deg.values()), max(in_deg.values()))
    w_max = float(weights.max())
    w_min = float(weights[weights > 0].min()) if (weights > 0).any() else 1e-9

    S = float((k_max + 1) * w_max)
    Q = max(int(np.ceil(np.log2(max(S / w_min, 2.0)))), 6)
    b = min(2 ** Q, 2048)
    bin_edges = np.linspace(0.0, S, b + 1)
    bin_centers = (bin_edges[:-1] + bin_edges[1:]) / 2.0
    hist, _ = np.histogram(weights, bins=bin_edges)
    P_obs = hist.astype(float)
    if P_obs.sum() > 0:
        P_obs /= P_obs.sum()

    # F[k][m] = probability that k draws of the empirical bin distribution have bin indices summing to m (k = 1 .. k_max - 1), by EXACT direct convolution.
    # Indices add without centring, so the FULL convolution is truncated to the first b bins (never mode="same", which would shift them). An occupied bin has
    # index <= b / (k_max + 1), so a k-fold sum (k <= k_max - 1) stays below b: truncation drops no mass and no mass wraps around (the former circular FFT
    # convolution coincided with this mathematically). Unlike the FFT, structurally zero bins stay exactly zero, so the `denom > 0` fallback below acts as written
    # instead of dividing FFT rounding noise by FFT rounding noise (runtime-dependent alpha: I6D1-gloss-runtime-diagnosis).
    F = {}
    if k_max >= 2:
        F[1] = P_obs.copy()
        for k in range(2, k_max):
            F[k] = np.convolve(F[k - 1], P_obs)[:b]

    gloss_alphas = []
    for i, j, w in zip(pdf["origin_station_id"], pdf["dest_station_id"], pdf["value"]):
        w = float(w)
        ki = out_deg.get(i, 1)
        kj = in_deg.get(j, 1)
        si = float(out_str.get(i, w))
        sj = float(in_str.get(j, w))
        if ki <= 1 or kj <= 1:
            gloss_alphas.append(0.0)
            continue
        fi_arr = F.get(ki - 1, np.zeros(b))
        fj_arr = F.get(kj - 1, np.zeros(b))
        valid = (P_obs > 0) & (bin_centers <= si) & (bin_centers <= sj)
        if not valid.any():
            gloss_alphas.append(1.0)
            continue
        w_t = bin_centers[valid]
        p_t = P_obs[valid]
        ri_idx = np.clip(((si - w_t) / S * b).astype(int), 0, b - 1)
        rj_idx = np.clip(((sj - w_t) / S * b).astype(int), 0, b - 1)
        vals = p_t * fi_arr[ri_idx] * fj_arr[rj_idx]
        denom = vals.sum()
        numer = vals[w_t >= w].sum()
        # denom == 0: the discretised null model assigns no probability to this edge. alpha = 1.0 is a conservative computational fallback (edge never retained
        # as significant), NOT an evaluated probability.
        gloss_alphas.append(float(numer / denom) if denom > 0 else 1.0)
    pdf = pdf.copy()
    pdf["gloss_alpha"] = gloss_alphas
    return pdf


# ── GloSS rank policy B (owner decision 2026-12-04; I6D1-gloss-rank-reproducibility-assessment) ──────────────────────────────────────
GLOSS_RANK_REL_EPS = 1e-13   # PROVISIONAL relative equivalence for ranking ONLY. Measured window over nbt20-25: float error <= 9.6e-16 (relative), exactly different adjacent
                             # alphas >= 7.3e-10 apart (relative); any epsilon strictly between gives the exact rational ranking. NOT derived from Python/Fabric agreement.


def gloss_rank(alpha, rel_eps: float = GLOSS_RANK_REL_EPS) -> np.ndarray:
    """Policy B dense rank (1 = lowest alpha = most significant) of ONE ranking partition (dataset, mode, kpi, day, slot).

    Equivalence classes are formed on the SORTED DISTINCT alpha values: a new class starts where the gap to the previous distinct value exceeds
    rel_eps * the larger value. The rule is deterministic, independent of row order and transitive by construction (chain grouping on sorted values; a
    pairwise |a - b| <= eps test would be neither). The alpha values themselves are never changed or rounded; only the rank key is. Values that the filter
    defines by rule (alpha 0.0 for an endpoint of degree <= 1, alpha 1.0 for the denominator-zero fallback) are ordinary values here: they tie with
    each other exactly as before, and with a value only if it lies within rel_eps of them (0.0 is never within rel_eps of a positive value).
    Raises ValueError on a non-finite or negative alpha (a validation failure, never ranked silently). There is deliberately NO upper bound: the filter's ratio is
    mathematically <= 1 but its float evaluation can exceed 1 by up to 2 ULP (observed: 486 rows of 1.65 M in nbt22/nbt25, 4.4e-16; exact value 1), and such a value
    ties with 1.0 under the policy."""
    a = np.asarray(alpha, dtype=float)
    if a.size == 0:
        return np.zeros(0, dtype=np.int64)
    if not np.isfinite(a).all() or (a < 0).any():
        raise ValueError("gloss_rank: alpha must be finite and non-negative")
    u, inv = np.unique(a, return_inverse=True)
    new_class = np.diff(u) > rel_eps * u[1:]          # u is strictly increasing and >= 0, so u[1:] > 0
    cls = np.concatenate([[0], np.cumsum(new_class)])
    return (cls[inv] + 1).astype(np.int64)


RANK_COLS = EDGE + ["day_code", "slot_id", "kpi_id", "kpi_value", "norm_weight", "alpha", "gloss_alpha"]
GLOSS_RANK_COL = "gloss_alpha_rnk"          # Fact_EdgeRanking column; computed by gloss_rank() only when asked for (default: SQL DENSE_RANK, unchanged)


def backbone_inputs(edge_kpi: pd.DataFrame, edges: pd.DataFrame) -> pd.DataFrame:
    """One row per ranked edge: EDGE, day_code, slot_id, kpi_id, value (backbone weight),
    kpi_value, norm_weight. Graph slices = (dataset, mode, kpi, day, slot)."""
    act = edge_kpi.assign(kpi_value=edge_kpi["value"], norm_weight=edge_kpi["value"])
    dist = edges[EDGE + ["distance_km"]].copy()
    dist["norm_weight"] = dist.groupby(["dataset_id", "mode_id"])["distance_km"].transform(_minmax)
    dist = dist.assign(day_code=None, slot_id=np.nan, kpi_id=KPI_DISTANCE,
                       value=dist["distance_km"], kpi_value=dist["distance_km"])
    cols = EDGE + ["day_code", "slot_id", "kpi_id", "value", "kpi_value", "norm_weight"]
    return pd.concat([act[cols], dist[cols]], ignore_index=True)


SLICE = ["dataset_id", "mode_id", "kpi_id", "day_code", "slot_id"]


def backbone_slice(pdf: pd.DataFrame, disparity: str | None = "legacy", gloss_rank_policy: bool = False) -> pd.DataFrame:
    """GloSS (and, only for `disparity="legacy"`, the LEGACY Disparity) on one graph slice (rows sorted for repeatability).
    disparity="legacy" (default): the legacy filter, for frozen reproduction and parity (`parity()` of compute_gold, 2019).
    disparity=None: CURRENT generation: the legacy Disparity is not computed and `alpha` is NULL; the ADR-002 outgoing
    Disparity is a separate product (`disparity_products`). GloSS and the Raw ranking input are identical in both modes.
    gloss_rank_policy=True: also return `gloss_alpha_rnk`, the policy B rank (`gloss_rank`) of this slice. Default False: columns and values are exactly
    RANK_COLS (the rank stays a SQL DENSE_RANK on the float alpha), so frozen reproduction and parity are untouched."""
    pdf = pdf.sort_values(["origin_station_id", "dest_station_id"]).reset_index(drop=True)
    if disparity == "legacy":
        out = gloss_filter(disparity_filter(pdf))[RANK_COLS]
    elif disparity is None:
        out = gloss_filter(pdf.assign(alpha=np.nan))[RANK_COLS]
    else:
        raise ValueError(f"disparity must be 'legacy' or None, not {disparity!r}")
    if gloss_rank_policy:
        out = out.assign(**{GLOSS_RANK_COL: gloss_rank(out["gloss_alpha"].values)})
    return out


def rankings(edge_kpi: pd.DataFrame, edges: pd.DataFrame, disparity: str | None = "legacy", gloss_rank_policy: bool = False) -> pd.DataFrame:
    """Fact_EdgeRanking rows. `disparity`, `gloss_rank_policy`: see backbone_slice (None = current generation, no legacy Disparity)."""
    bb = backbone_inputs(edge_kpi, edges)
    parts = [backbone_slice(g, disparity, gloss_rank_policy) for _, g in bb.groupby(SLICE, dropna=False, sort=True)]
    return pd.concat(parts, ignore_index=True)


# ── Outgoing Disparity (ADR-002): significance and ranking ──────────────────

LR_TESTABLE, LR_NOT_TESTABLE = "TESTABLE", "NOT_TESTABLE"
LR_REASON_OUT_DEGREE = "OUT_DEGREE_LE_ONE"
LOG_ALPHA_TIE = 1e-12   # absolute tolerance on log(alpha_out) below which two edges are mathematically tied (float noise is ~1e-15)
# Owner decision (Stage A): an edge OUTSIDE the positive Disparity universe is NOT_ELIGIBLE, not NOT_TESTABLE. A zero or negative weight has the
# reason NON_POSITIVE_WEIGHT; a missing / non-finite input is a validation finding (counted in disparity_outgoing(...).attrs["excluded"]) and is never
# TESTABLE. `disparity_outgoing` itself only returns the positive universe (TESTABLE / NOT_TESTABLE); NOT_ELIGIBLE is the status the export gives
# to an edge of the Raw grid that has no row in it, and the loader (sql/v2/15) accepts the same status if a producer represents it.
LR_NOT_ELIGIBLE = "NOT_ELIGIBLE"
LR_REASON_NON_POSITIVE = "NON_POSITIVE_WEIGHT"
OUTGOING_COLS = ["origin_station_id", "dest_station_id", "value", "s_out", "k_out", "p_out", "alpha_out",
                 "disparity_significance", "disparity_rank", "local_relevance_status", "local_relevance_reason"]


def disparity_outgoing(pdf: pd.DataFrame) -> pd.DataFrame:
    """TfL outgoing-only Disparity (ADR-002) for ONE analytical family: Demand = original passenger flow, Service = original
    scheduled frequency (never min-max normalised values).

    pdf: origin_station_id, dest_station_id, value (original weight; rows of the same directed pair are ADDITIVE, e.g. one
         row per line). Rows with a missing, non-finite, zero or negative weight and self-loops are not eligible; their counts
         are in `result.attrs["excluded"]`.
    Eligible rows are summed per directed pair first, so k_out counts distinct positive destinations, then per origin i:
        s_out(i) = sum of its positive outgoing weights,  k_out(i) = number of distinct positive destinations
        k_out > 1:  p_out = w / s_out,  alpha_out = (1 - p_out)^(k_out - 1)  (evaluated stably, never rounded or clamped),
                    disparity_significance = 1 - alpha_out  (larger = stronger outgoing local relevance), TESTABLE
        k_out <= 1: NOT_TESTABLE (reason OUT_DEGREE_LE_ONE); alpha, significance and rank are null, never 0 / epsilon / maximum.
    The destination's incoming strength / degree is not used. i->j and j->i are separate edges, each judged by its own origin.
    disparity_rank = dense rank of the TESTABLE edges by alpha_out ascending (= disparity_significance descending), computed on
    the unrounded value (mathematically tied alphas, equal within LOG_ALPHA_TIE in log space, are snapped together): ties share a rank, NOT_TESTABLE edges have none. Rows are returned ordered by rank, then
    origin, then destination, so the output order is deterministic. No threshold, hypothesis test or FDR is applied: no edge is
    removed. Raises ValueError when a TESTABLE edge breaks 0 < p_out < 1 or 0 < alpha_out < 1 (a validation failure)."""
    raw = pdf[["origin_station_id", "dest_station_id", "value"]]
    w = pd.to_numeric(raw["value"], errors="coerce")
    finite = np.isfinite(w)
    self_loop = raw["origin_station_id"].eq(raw["dest_station_id"])
    excluded = {"missing_or_non_finite": int((~finite).sum()), "zero": int((finite & (w == 0)).sum()),
                "negative": int((finite & (w < 0)).sum()), "self_loop": int((finite & (w > 0) & self_loop).sum())}
    ok = finite & (w > 0) & ~self_loop
    e = (raw.loc[ok].assign(value=w[ok]).groupby(["origin_station_id", "dest_station_id"], as_index=False, sort=True)["value"].sum())
    e["s_out"] = e.groupby("origin_station_id")["value"].transform("sum")
    e["k_out"] = e.groupby("origin_station_id")["value"].transform("size").astype(int)
    test = e["k_out"] > 1
    p = (e["value"] / e["s_out"]).where(test)
    # 1 - p is taken as the other outgoing weights over s_out, not as 1 - (w / s_out): the subtraction would cancel when one
    # edge dominates (p -> 1) and lose precision in alpha. Mathematically log(1 - p) = log1p(-p).
    q = ((e["s_out"] - e["value"]) / e["s_out"]).where(test)
    with np.errstate(divide="ignore", invalid="ignore"):
        log_alpha = ((e["k_out"] - 1) * np.log(q)).where(test)
    bad = test & ~((p > 0) & (p < 1) & np.isfinite(log_alpha) & (log_alpha < 0) & (log_alpha > np.log(np.finfo(float).tiny)))
    if bad.any():
        raise ValueError(f"disparity_outgoing: {int(bad.sum())} TESTABLE edge(s) break 0 < p_out < 1 / 0 < alpha_out < 1")
    # Mathematically equal alphas ((24/30)^2 and 27/75 are both exactly 0.64) differ by float noise in log space, and noise must not
    # split a tie: values within LOG_ALPHA_TIE of each other form one tie group, snapped to its first value, so the group shares one
    # stored alpha_out, one significance and one dense rank (a plain SQL DENSE_RANK on alpha_out reproduces the stored rank exactly).
    la_t = log_alpha[test].sort_values(kind="mergesort")
    grp = (la_t.diff() > LOG_ALPHA_TIE).cumsum()
    log_alpha = log_alpha.copy()
    log_alpha.loc[la_t.index] = la_t.groupby(grp).transform("first")
    e["p_out"] = p
    e["alpha_out"] = np.exp(log_alpha)
    e["disparity_significance"] = -np.expm1(log_alpha)            # = 1 - alpha_out, without cancellation
    e["disparity_rank"] = pd.array(log_alpha.rank(method="dense", ascending=True), dtype="Int64")
    e["local_relevance_status"] = np.where(test, LR_TESTABLE, LR_NOT_TESTABLE)
    e["local_relevance_reason"] = np.where(test, None, LR_REASON_OUT_DEGREE)
    out = e.assign(_la=log_alpha).sort_values(["_la", "origin_station_id", "dest_station_id"], na_position="last",
                                              kind="mergesort").drop(columns="_la").reset_index(drop=True)
    out = out[OUTGOING_COLS]
    out.attrs["excluded"] = excluded
    return out


def disparity_outgoing_families(df: pd.DataFrame, by: list[str] | None = None) -> pd.DataFrame:
    """`disparity_outgoing` independently inside each analytical family (default key = SLICE, the repository's graph-slice key
    dataset / mode / KPI / day / slot). Families are never pooled; the family columns lead the result."""
    by = list(by or SLICE)
    parts = []
    for key, g in df.groupby(by, dropna=False, sort=True):
        r = disparity_outgoing(g)
        key = key if isinstance(key, tuple) else (key,)
        for i, (col, val) in enumerate(zip(by, key)):
            r.insert(i, col, val)
        parts.append(r)
    return pd.concat(parts, ignore_index=True) if parts else pd.DataFrame(columns=by + OUTGOING_COLS)


# ── Current Disparity products (ADR-002): Demand and Service only ────────────

DISPARITY_PRODUCT_VERSION = "outgoing-v1"                     # tfl.Fact_EdgeDisparity.product_version; every row of that table
DISPARITY_KPIS = (KPI_TRAFFIC, KPI_SERVICE)                   # ADR-002 scope. KPI 5, 6 and the 2019 operations KPIs are excluded
DISPARITY_PRODUCT_COLS = ["dataset_id", "product_version", "mode_id", "origin_station_id", "dest_station_id", "day_code",
                          "slot_id", "kpi_id", "weight_original", "s_out", "k_out", "disparity_status",
                          "disparity_not_testable_reason", "alpha_out", "disparity_significance", "disparity_rank"]


def raw_qhr_weights(rows: pd.DataFrame, edges: pd.DataFrame, kpi_id: int, col: str) -> pd.DataFrame:
    """Original weights of the QUARTER-HOUR slots (slot_id > 100), positive only, on the dataset's edges: the companion of
    `raw_period_weights` (period slots). Same input frame; the weights are summed over every line, never normalised."""
    r = rows[rows.slot_id > 100].groupby(EDGE + ["day_code", "slot_id"], as_index=False)[col].sum()
    r = r.merge(edges[EDGE].drop_duplicates(), on=EDGE, how="inner")
    r = r[r[col] > 0]
    return r.assign(kpi_id=kpi_id, value=r[col].astype(float))[EDGE + ["day_code", "slot_id", "kpi_id", "value"]]


def disparity_products(original: pd.DataFrame, kpi_id: int, version: str = DISPARITY_PRODUCT_VERSION) -> pd.DataFrame:
    """ADR-002 outgoing Disparity rows of one KPI (Demand = 4, Service = 7) in the persisted contract
    (`DISPARITY_PRODUCT_COLS`, staged as stg_disp_edge_disparity, loaded into tfl.Fact_EdgeDisparity).
    original: EDGE + day_code, slot_id, kpi_id, value, the ORIGINAL weights (`raw_period_weights` + `raw_qhr_weights`).
    Families are the repository's graph slices (SLICE: dataset, mode, KPI, day, slot), never pooled. NOT_TESTABLE rows keep
    their weight, s_out and k_out and have null alpha_out, disparity_significance and disparity_rank."""
    if kpi_id not in DISPARITY_KPIS:
        raise ValueError(f"outgoing Disparity is defined for Demand (4) and Service (7) only, not kpi {kpi_id}")
    o = original[original.kpi_id == kpi_id]
    if o.empty:
        return pd.DataFrame(columns=DISPARITY_PRODUCT_COLS)
    r = disparity_outgoing_families(o[SLICE + ["origin_station_id", "dest_station_id", "value"]], by=SLICE)
    r = r.rename(columns={"value": "weight_original", "local_relevance_status": "disparity_status",
                          "local_relevance_reason": "disparity_not_testable_reason"})
    r["product_version"] = version
    return r[DISPARITY_PRODUCT_COLS]


def disparity_demand(link_load: pd.DataFrame, edges: pd.DataFrame, version: str = DISPARITY_PRODUCT_VERSION) -> pd.DataFrame:
    """Current Demand Disparity from the ORIGINAL passenger flow. link_load: dataset_id, mode_id, origin_station_id,
    dest_station_id, day_code, slot_id, passengers (pair or line level, every slot); edges: the dataset's edges."""
    o = pd.concat([raw_period_weights(link_load, edges, KPI_TRAFFIC, "passengers"),
                   raw_qhr_weights(link_load, edges, KPI_TRAFFIC, "passengers")], ignore_index=True)
    return disparity_products(o, KPI_TRAFFIC, version)


def disparity_service(link_freq: pd.DataFrame, edges: pd.DataFrame, version: str = DISPARITY_PRODUCT_VERSION) -> pd.DataFrame:
    """Current Service Disparity from the ORIGINAL scheduled frequency (trains; service intensity, not capacity).
    link_freq: `service_input` rows (dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, trains)."""
    o = pd.concat([raw_period_weights(link_freq, edges, KPI_SERVICE, "trains"),
                   raw_qhr_weights(link_freq, edges, KPI_SERVICE, "trains")], ignore_index=True)
    return disparity_products(o, KPI_SERVICE, version)


# ── Service (2019 only): trains per directed station pair ───────────────────

def service_kpis(link_freq: pd.DataFrame, edges: pd.DataFrame) -> pd.DataFrame:
    """
    link_freq: dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, trains (line level)
    edges:     the dataset's edges (as edge_kpis); pairs outside them are ignored, so Service lives on the same network
               as every other 2019 output.
    Service of a directed pair = trains summed over EVERY line serving it (as traffic sums passengers).
    Same shape as the traffic KPI: periods min-max normalised per (mode, day, period) over all edges (zero when nothing
    runs), quarter-hours = raw trains, rows with trains > 0 only. Returns Fact_EdgeKpi rows (kpi_id = KPI_SERVICE).
    """
    slot = ["day_code", "slot_id"]
    raw = link_freq.groupby(EDGE + slot, as_index=False)["trains"].sum()
    raw = raw.merge(edges[EDGE].drop_duplicates(), on=EDGE, how="inner")
    days = link_freq[["dataset_id", "day_code"]].drop_duplicates()
    grid = (edges[EDGE].drop_duplicates().merge(days, on="dataset_id")
            .merge(pd.DataFrame({"slot_id": PERIOD_SLOTS}), how="cross"))
    per = grid.merge(raw, on=EDGE + slot, how="left")
    per["trains"] = per["trains"].fillna(0.0)
    per["value"] = per.groupby(["dataset_id", "mode_id", "day_code", "slot_id"])["trains"].transform(_minmax)
    qhr = raw[(raw.slot_id >= 101) & (raw.trains > 0)]
    return pd.concat([per[EDGE + slot].assign(kpi_id=KPI_SERVICE, value=per["value"]),
                      qhr[EDGE + slot].assign(kpi_id=KPI_SERVICE, value=qhr["trains"])], ignore_index=True)


_MODE_ID = {"dlr": 1, "overground": 2, "tube": 3}                                # tfl.Dim_Mode
_PERIOD_SLOT_ID = {p: i + 1 for i, p in enumerate(["Morning", "AM Peak", "Midday", "PM Peak", "Evening", "Late"])}


def _qhr_slot_ids() -> dict[str, int]:
    """'0500-0515' → 101 … '0445-0500' → 196 (tfl.Dim_Slot quarter-hours, 05:00 first)."""
    out, m = {}, 5 * 60
    for i in range(96):
        s, e = m % 1440, (m + 15) % 1440
        out[f"{s // 60:02d}{s % 60:02d}-{e // 60:02d}{e % 60:02d}"] = 101 + i
        m += 15
    return out


def service_input(link_freq: pd.DataFrame) -> pd.DataFrame:
    """numbat.build_freq19 rows (mode, slot_code, granularity, trains…) → the columns service_kpis expects
    (mode_id, slot_id). Fails loudly on an unknown mode or slot instead of dropping rows."""
    qhr = _qhr_slot_ids()
    lf = link_freq.assign(mode_id=link_freq["mode"].map(_MODE_ID))
    lf["slot_id"] = [_PERIOD_SLOT_ID.get(s) if g == "period" else qhr.get(s)
                     for s, g in zip(lf.slot_code, lf.granularity)]
    if lf[["mode_id", "slot_id"]].isna().any().any():
        raise ValueError("link_freq has an unknown mode or slot code")
    return lf.astype({"mode_id": int, "slot_id": int})


def loads_input(link_load: pd.DataFrame) -> pd.DataFrame:
    """numbat.build_loads19 rows (mode, slot_code, granularity, passengers…) → (mode_id, slot_id), same mapping and the
    same loud failure as service_input (the two sheets share their layout)."""
    return service_input(link_load)


def service_rankings(edge_kpi: pd.DataFrame, disparity: str | None = "legacy", gloss_rank_policy: bool = False) -> pd.DataFrame:
    """GloSS (+ the LEGACY Disparity unless disparity=None) per (mode, day, slot) slice of the Service KPI, weights = the KPI
    value (as traffic)."""
    bb = edge_kpi[edge_kpi.kpi_id == KPI_SERVICE]
    bb = bb.assign(kpi_value=bb["value"], norm_weight=bb["value"])
    parts = [backbone_slice(g, disparity, gloss_rank_policy) for _, g in bb.groupby(SLICE, dropna=False, sort=True)]
    return pd.concat(parts, ignore_index=True)


# ── Communities ─────────────────────────────────────────────────────────────

def raw_period_weights(rows: pd.DataFrame, edges: pd.DataFrame, kpi_id: int, col: str) -> pd.DataFrame:
    """Edge weights for COMMUNITY DETECTION: the RAW count per directed pair (passengers for traffic, trains for Service),
    summed over every line, per (day, period). Never the min-max normalised KPI value and never a significance (alpha):
    min-max shifts the weights whenever a period's minimum is above zero, so the partition would depend on the
    normalisation. Backbones / rankings keep their own (normalised) weights.
    rows:  dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, <col>  (line level or pair level)
    edges: the dataset's edges; pairs outside them are ignored (same network as every other output of the dataset).
    Returns the frame `communities()` expects: EDGE + day_code, slot_id, kpi_id, value (period slots, value > 0)."""
    r = rows[rows.slot_id.isin(PERIOD_SLOTS)].groupby(EDGE + ["day_code", "slot_id"], as_index=False)[col].sum()
    r = r.merge(edges[EDGE].drop_duplicates(), on=EDGE, how="inner")
    r = r[r[col] > 0]
    return r.assign(kpi_id=kpi_id, value=r[col].astype(float))[EDGE + ["day_code", "slot_id", "kpi_id", "value"]]


def _build_graph(grp: pd.DataFrame):
    """Merge directed edges into an undirected weighted nx.Graph (sorted → repeatable).
    Weight = the frame's `value`: raw counts for traffic / Service (raw_period_weights), 1/km for the distance partition."""
    import networkx as nx
    ew = {}
    for u, v, w in zip(grp["origin_station_id"], grp["dest_station_id"], grp["value"]):
        w = float(w)
        if u == v or w <= 0:
            continue
        k = (min(u, v), max(u, v))
        ew[k] = ew.get(k, 0.0) + w
    if not ew:
        return None
    G = nx.Graph()
    for (u, v), w in sorted(ew.items()):
        G.add_edge(u, v, weight=w)
    return G


def _louvain(G):
    import networkx.algorithms.community as nxc
    return nxc.louvain_communities(G, weight="weight", seed=42)


def _dendrogram(communities, G):
    """Average-linkage merge sequence over the communities (inter-community weight → merges first)."""
    from scipy.cluster.hierarchy import linkage
    from scipy.spatial.distance import squareform
    n = len(communities)
    if n < 2:
        return []
    node_to_idx = {node: idx for idx, s in enumerate(communities) for node in s}
    W = np.zeros((n, n))
    for u, v, data in G.edges(data=True):
        ia, ib = node_to_idx.get(u), node_to_idx.get(v)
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
        ca, cb = id_map[int(ai)], id_map[int(bi)]
        id_map[n + level] = next_id
        rows.append({"level": level, "comm_a": ca, "comm_b": cb,
                     "merge_weight": round(float(max_w - dist), 6), "parent_id": next_id})
        next_id += 1
    return rows


def _spectral_cg(G, I=SCG_BINS):
    """Spectral Coarse-Graining — Gfeller & De Los Rios, PRL 2007 (verbatim from 2019)."""
    import networkx as nx
    nodes = list(G.nodes())
    n = len(nodes)
    if n < 3:
        return [frozenset([node]) for node in nodes]
    A = nx.to_numpy_array(G, nodelist=nodes, weight="weight")
    col_sums = A.sum(axis=0)
    col_sums[col_sums == 0] = 1.0
    W = A / col_sums[np.newaxis, :]
    eigenvalues, left_vecs = np.linalg.eig(W.T)
    eigenvalues = eigenvalues.real
    left_vecs = left_vecs.real
    idx = np.argsort(-eigenvalues)
    eigenvalues = eigenvalues[idx]
    left_vecs = left_vecs[:, idx]
    top_ev = eigenvalues[1:min(n, 21)]
    if len(top_ev) > 1:
        gaps = top_ev[:-1] - top_ev[1:]
        S = int(np.argmax(gaps)) + 1
    else:
        S = 1
    S = max(1, min(S, 10))
    vecs = left_vecs[:, 1:S + 1]

    def bin_vec(v):
        lo, hi = v.min(), v.max()
        if hi == lo:
            return np.zeros(n, dtype=int)
        return np.floor((v - lo) / (hi - lo + 1e-12) * I).astype(int).clip(0, I - 1)

    bin_codes = np.array([bin_vec(vecs[:, s]) for s in range(S)]).T
    _, labels = np.unique(bin_codes, axis=0, return_inverse=True)
    labels = np.asarray(labels).ravel()
    communities = [frozenset(nodes[i] for i in range(n) if labels[i] == c) for c in range(labels.max() + 1)]
    return [c for c in communities if c]


def community_graphs(edge_kpi: pd.DataFrame, edges: pd.DataFrame, kpi_id: int = KPI_TRAFFIC, distance: bool = True):
    """Yields (key dict, graph input frame) for every community slice of one activity KPI (traffic by default;
    service for the 2019 Service perspective, which has no 1/distance partition: distance=False)."""
    per = edge_kpi[(edge_kpi.kpi_id == kpi_id) & edge_kpi.slot_id.isin(PERIOD_SLOTS)]
    for (ds, day, slot, mode), g in per.groupby(["dataset_id", "day_code", "slot_id", "mode_id"], sort=True):
        yield dict(dataset_id=ds, mode_id=mode, kpi_id=kpi_id, day_code=day, slot_id=slot), g
    agg = per.groupby(EDGE, as_index=False)["value"].sum()
    for (ds, mode), g in agg.groupby(["dataset_id", "mode_id"], sort=True):
        yield dict(dataset_id=ds, mode_id=mode, kpi_id=kpi_id, day_code=None, slot_id=None), g
    if not distance:
        return
    inv = edges[edges.distance_km > 0].assign(value=lambda e: (1.0 / e.distance_km).round(6))
    for (ds, mode), g in inv.groupby(["dataset_id", "mode_id"], sort=True):
        yield dict(dataset_id=ds, mode_id=mode, kpi_id=KPI_DISTANCE, day_code=None, slot_id=None), g


def communities(edge_kpi: pd.DataFrame, edges: pd.DataFrame, kpi_id: int = KPI_TRAFFIC,
                distance: bool = True) -> dict[str, pd.DataFrame]:
    """Returns {'community', 'station_community', 'dendrogram'} frames (warehouse column names)."""
    import networkx.algorithms.community as nxc
    comm, station, dendro = [], [], []
    for key, g in community_graphs(edge_kpi, edges, kpi_id, distance):
        G = _build_graph(g)
        if G is None or G.number_of_nodes() < 2:
            continue
        for method in ("louvain", "spectral"):
            parts = _louvain(G) if method == "louvain" else _spectral_cg(G)
            mod = round(nxc.quality.modularity(G, parts, weight="weight"), 6) if method == "louvain" else None
            for cid, nodes in enumerate(parts):
                station += [{**key, "station_id": s, "method": method, "community_id": cid, "modularity": mod}
                            for s in sorted(nodes)]
                comm.append({**key, "method": method, "community_id": cid, "size": len(nodes), "modularity": mod,
                             "color": COMMUNITY_COLORS[cid % len(COMMUNITY_COLORS)]})
            if method == "louvain":
                dendro += [{**key, **r} for r in _dendrogram(parts, G)]
    return {"community": pd.DataFrame(comm), "station_community": pd.DataFrame(station),
            "dendrogram": pd.DataFrame(dendro)}
