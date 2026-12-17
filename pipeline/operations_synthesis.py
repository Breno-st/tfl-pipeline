"""Operations synthesis (I6H): Demand vs Service alignment across years, modes, days and periods, as one compact per-dataset product.

Pure pandas, built from the warehouse snapshot tables already used by `pipeline/crosslayer.py` (it REUSES its Kendall tau-b, its NMI and its
partitions; nothing in crosslayer.py, in the Disparity product or in any published file is changed). Every statistic names its population;
nothing is imputed; null = undefined, never zero.

Definitions (ADR-004, INVARIANTS.md):
  matched population   Absolute (RAW): the directed edges with a positive original weight in BOTH layers (Demand passengers, Service trains).
                       Local (DISPARITY): the directed edges TESTABLE in both layers (outgoing-v1; significance = 1 - alpha_out).
  retained fraction    t % of the MATCHED population in EACH layer, ranked by that layer's own value (RAW weight / Disparity significance).
                       Nominal count k = N - ceil((100 - t) * (N - 1) / 100) (exact integers); every edge tied with the k-th value is kept
                       (value >= the cut), so the ACTUAL retained fraction can exceed t and differs between the layers: both are reported.
  Jaccard              |D intersect S| / |D union S| of the two retained sets of directed edges (undefined when both are empty).
  Kendall tau-b        crosslayer.kendall_tau_b on the matched population (same as the frozen Analysis Pack).
  strict leakage       Share of passenger flow crossing community boundaries, with ONE eligible-flow denominator for the Structure, Demand
                       and Service partitions: the passenger flow of the directed Demand edges whose endpoints are assigned in ALL THREE
                       partitions of the family. (crosslayer.leakage uses, per partition, the edges assigned in that partition; that value is
                       exported as `own_<layer>` so the frozen Analysis Pack can be reproduced. The frozen ledger's 451 of 576 orderings are on
                       those separate denominators; on the shared one the order of nbt23 DLR Sunday Early flips, giving 450.)
  divergence           retained at t = DIVERGENCE_T in the Demand layer but not the Service layer (DEMAND_ONLY) or the reverse (SERVICE_ONLY),
                       among the edges matched in a period. Persistent = divergent in the same direction in all six periods; period-specific =
                       divergent in exactly one period (day and mode fixed).
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd

import crosslayer as cl

SCHEMA = "operations-synthesis-v1"
THRESHOLDS = (5, 10, 20, 30, 50)
DIVERGENCE_T = 10
SIG_DECIMALS = 12      # Disparity significances are ranked after rounding to 12 decimals: values equal in exact arithmetic differ by ~4e-16 in floating
                       # point and would otherwise be ordered by noise at the retention cut (retained sets only; tau-b stays on the stored values)
PERIODS = ["Morning", "AM Peak", "Midday", "PM Peak", "Evening", "Late"]
MODE = {1: "dlr", 2: "overground", 3: "tube"}
PAIRS = ("structure_demand", "structure_service", "demand_service")
LAYERS = ("STRUCTURE", "DEMAND", "SERVICE")


def nominal_count(n: int, t: int) -> int:
    """positions i = 0 (lowest) .. n-1 with i/(n-1) >= 1 - t/100, in exact integers (the WP01 rule)."""
    if n <= 0:
        return 0
    if n == 1:
        return 1
    return n - -(-((100 - t) * (n - 1)) // 100)


def retained(values: np.ndarray, t: int) -> np.ndarray:
    """boolean mask: the nominal top-t% of `values` plus every value tied with the k-th largest."""
    n = len(values)
    k = nominal_count(n, t)
    if k <= 0:
        return np.zeros(n, dtype=bool)
    cut = np.sort(values)[::-1][k - 1]
    return values >= cut


def _f(x):
    return None if x is None or (isinstance(x, float) and math.isnan(x)) else float(x)


def _matched(disp: pd.DataFrame):
    dem, srv = cl._split(disp, cl.KPI_DEMAND), cl._split(disp, cl.KPI_SERVICE)
    dem, srv = dem[dem.slot_id <= 6], srv[srv.slot_id <= 6]
    key = cl.FAMILY + ["origin_station_id", "dest_station_id"]
    return dem, srv, dem.merge(srv, on=key, how="inner", suffixes=("_d", "_s"))


def _set_stats(a: np.ndarray, b: np.ndarray):
    """(jaccard, retained fraction demand, retained fraction service, intersection, union) for each threshold."""
    n = len(a)
    j, fd, fs = [], [], []
    for t in THRESHOLDS:
        if n == 0:
            j.append(None); fd.append(None); fs.append(None)
            continue
        ra, rb = retained(a, t), retained(b, t)
        u = int((ra | rb).sum())
        j.append(None if u == 0 else round(int((ra & rb).sum()) / u, 6))
        fd.append(round(int(ra.sum()) / n, 6)); fs.append(round(int(rb.sum()) / n, 6))
    return j, fd, fs


def families(disp: pd.DataFrame, sc: pd.DataFrame, cm: pd.DataFrame, kpi_names: dict) -> list[dict]:
    """One record per (mode, day, period): Absolute and Disparity alignment, NMI, strict-denominator leakage."""
    P = cl._partitions(sc, cm, kpi_names)
    dem, srv, m = _matched(disp)
    rows = []
    for (mode, day, slot), g in m.groupby(cl.FAMILY, sort=True):
        mode, slot = int(mode), int(slot)
        nd = int(((dem.mode_id == mode) & (dem.day_code == day) & (dem.slot_id == slot)).sum())
        ns = int(((srv.mode_id == mode) & (srv.day_code == day) & (srv.slot_id == slot)).sum())
        rec = {"mode": MODE[mode], "day": day, "slot": slot, "n_demand": nd, "n_service": ns, "n_matched": len(g)}
        a, b = g.weight_original_d.to_numpy(float), g.weight_original_s.to_numpy(float)
        tau, p = cl.kendall_tau_b(a, b)
        j, fd, fs = _set_stats(a, b)
        rec["raw"] = {"n": len(g), "tau_b": tau, "jaccard": j, "ret_demand": fd, "ret_service": fs}
        td = g[(g.disparity_status_d == "TESTABLE") & (g.disparity_status_s == "TESTABLE")]
        a, b = td.disparity_significance_d.to_numpy(float), td.disparity_significance_s.to_numpy(float)
        tau, p = cl.kendall_tau_b(a, b)                       # tau-b on the stored significance: identical to the frozen Analysis Pack
        j, fd, fs = _set_stats(np.round(a, SIG_DECIMALS), np.round(b, SIG_DECIMALS))     # sets: equal values tie (see SIG_DECIMALS)
        rec["disparity"] = {"n": len(td), "tau_b": tau, "jaccard": j, "ret_demand": fd, "ret_service": fs}
        # NMI (same partitions and function as the frozen cross-layer product)
        nmi = {}
        for (la, lb), name in cl.M_NMI.items():
            ka = (la, mode, cl.AGG_DAY, cl.AGG_SLOT) if la == "STRUCTURE" else (la, mode, day, slot)
            kb = (lb, mode, day, slot)
            nmi[name] = None
            if ka in P and kb in P:
                r = cl.partition_comparison(P[ka][0], P[kb][0]); r.pop("diag")
                nmi[name] = {"nmi": _f(r["nmi"]), "n_common": r["n_common"]}
        rec["nmi"] = {"structure_demand": nmi.get("NMI_STRUCTURE_DEMAND"), "structure_service": nmi.get("NMI_STRUCTURE_SERVICE"),
                      "demand_service": nmi.get("NMI_DEMAND_SERVICE")}
        rows.append(rec)
    # strict leakage: one eligible-flow denominator for the three partitions
    dflow = dem
    byfam = {k: g for k, g in dflow.groupby(cl.FAMILY, sort=True)}
    for rec in rows:
        mode = {v: k for k, v in MODE.items()}[rec["mode"]]
        g = byfam.get((mode, rec["day"], rec["slot"]))
        rec["leakage"] = None
        if g is None:
            continue
        keys = {L: ((L, mode, cl.AGG_DAY, cl.AGG_SLOT) if L == "STRUCTURE" else (L, mode, rec["day"], rec["slot"])) for L in LAYERS}
        if any(k not in P for k in keys.values()):
            continue
        part = {L: P[k][0] for L, k in keys.items()}
        co = {L: g.origin_station_id.map(part[L]) for L in LAYERS}
        cd = {L: g.dest_station_id.map(part[L]) for L in LAYERS}
        elig = np.logical_and.reduce([(co[L].notna() & cd[L].notna()).to_numpy() for L in LAYERS])
        w = g.weight_original.to_numpy(float)
        den = float(w[elig].sum())
        out = {"total_flow": float(w.sum()), "eligible_flow": den, "n_edges": len(g), "n_eligible_edges": int(elig.sum())}
        for L in LAYERS:
            cross = elig & (co[L].to_numpy() != cd[L].to_numpy())
            out[L.lower()] = None if den == 0 else round(float(w[cross].sum()) / den, 6)
            # reconciliation with the frozen Analysis Pack (crosslayer.leakage): the SAME crossing flow over the flow of the edges assigned in THIS partition only
            inc = (co[L].notna() & cd[L].notna()).to_numpy()
            own_den = float(w[inc].sum())
            out["own_" + L.lower()] = None if own_den == 0 else round(float(w[inc & (co[L].to_numpy() != cd[L].to_numpy())].sum()) / own_den, 6)
        rec["leakage"] = out
    return rows


def divergence(disp: pd.DataFrame, names: dict) -> dict:
    """Persistent and period-specific Demand/Service divergences at t = DIVERGENCE_T (Absolute backbone), per (mode, day)."""
    dem, srv, m = _matched(disp)
    out = []
    for (mode, day), g in m.groupby(["mode_id", "day_code"], sort=True):
        cat = {}
        for slot, h in g.groupby("slot_id"):
            rd, rs = retained(h.weight_original_d.to_numpy(float), DIVERGENCE_T), retained(h.weight_original_s.to_numpy(float), DIVERGENCE_T)
            for o, d_, a_, b_, wd, ws in zip(h.origin_station_id, h.dest_station_id, rd, rs, h.weight_original_d, h.weight_original_s):
                c = cat.setdefault((o, d_), {})
                c[int(slot)] = ("DEMAND_ONLY" if a_ and not b_ else "SERVICE_ONLY" if b_ and not a_ else "BOTH" if a_ else "NEITHER", float(wd), float(ws))
        n_all = n_pers_d = n_pers_s = n_spec_d = n_spec_s = n_any = 0
        pers = []
        for (o, d_), c in cat.items():
            cats = [v[0] for v in c.values()]
            nd, ns = cats.count("DEMAND_ONLY"), cats.count("SERVICE_ONLY")
            if nd or ns:
                n_any += 1
            if len(c) == 6:
                n_all += 1
                if nd == 6:
                    n_pers_d += 1; pers.append(("DEMAND_ONLY", o, d_, float(np.mean([v[1] for v in c.values()])), float(np.mean([v[2] for v in c.values()]))))
                if ns == 6:
                    n_pers_s += 1; pers.append(("SERVICE_ONLY", o, d_, float(np.mean([v[1] for v in c.values()])), float(np.mean([v[2] for v in c.values()]))))
            if nd == 1 and ns == 0:
                n_spec_d += 1
            if ns == 1 and nd == 0:
                n_spec_s += 1
        top = lambda kind: [{"origin": names.get(o, o), "dest": names.get(d_, d_), "mean_passengers": round(wd, 3), "mean_trains": round(ws, 3)}
                            for k_, o, d_, wd, ws in sorted([p for p in pers if p[0] == kind], key=lambda p: -p[3])[:5]]
        out.append({"mode": MODE[int(mode)], "day": day, "n_edges_all_six_periods": n_all, "n_edges_divergent_any": n_any,
                    "persistent_demand_only": n_pers_d, "persistent_service_only": n_pers_s,
                    "period_specific_demand_only": n_spec_d, "period_specific_service_only": n_spec_s,
                    "top_persistent_demand_only": top("DEMAND_ONLY"), "top_persistent_service_only": top("SERVICE_ONLY")})
    return {"threshold": DIVERGENCE_T, "rows": out}


def build(disp: pd.DataFrame, sc: pd.DataFrame, cm: pd.DataFrame, kpi_names: dict, stations: pd.DataFrame, dataset_id: str, year: int) -> dict:
    names = dict(zip(stations.station_id, stations.name.str.replace(r"\s+(Underground|DLR|Rail)? ?Station$", "", regex=True)))
    fam = families(disp, sc, cm, kpi_names)
    return {"schema": SCHEMA, "dataset": dataset_id, "year": year, "periods": PERIODS, "thresholds": list(THRESHOLDS),
            "product_version": cl.PRODUCT_VERSION, "families": fam, "divergence": divergence(disp, names)}
