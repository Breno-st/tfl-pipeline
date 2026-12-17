"""Robust community similarity (additive product, NOT part of export.requests() / path() / compute(); community-similarity.json, the frozen 2019 export and the 754-response parity are untouched).

WHY: Louvain is a heuristic. community-similarity.json computes each NMI between the Structure / Demand / Service partitions from ONE run (seed 42); the stored `stability` (mean NMI of the
seed-42 partition to five other seeds) is as low as 0.76 on small graphs (DLR, 45 stations), so a single-seed NMI can be an outlier (e.g. a year value far from its day values). This product
adds the ROBUST figure: the MEDIAN NMI over SEEDS = (42, 1, 2, 3, 4, 5), with the min / max spread, for the `year` and `day` scopes (bands are NOT covered).

Method (nothing of Louvain, Disparity, GloSS, ranking or the NMI definition changes): for each mode, scope and seed s, the Louvain partitions (networkx louvain_communities(G, weight='weight',
seed=s), resolution 1, graphs from gold._build_graph exactly as export._sim_partition) of Structure (1/km, edges with distance > 0), Demand (passengers) and Service (trains); then the three NMI
pairs (arithmetic average) on the stations present in the three partitions OF THAT SEED (the rule of export._sim_cell); a layer with fewer than two communities there gives no NMI for that seed
(null, excluded from the median). Seed 42 is the reference run: its values equal the published single-seed NMI of community-similarity.json (identical call to gold._louvain, same rounding).
Per pair: values (SEEDS order, null where insufficient), median over the non-null values (rounded to 4 decimals), min, max, n = number of non-null values.
`stability` per layer = the figure of community-similarity.json for the scope (mean NMI of the layer's seed-42 partition to seeds 1..5; null when the layer has no partition).
Structure is static per mode: its partition per seed is computed once per mode and reused in every scope (identical to re-running it, Louvain is deterministic for a given seed).

File: <dataset>/community-similarity-robust.json, schema tfl.similarity-robust/1: {"meta": {...}, "cells": {mode: {"year": CELL, "day": {dayCode: CELL}, "summary": SUMMARY}}}, (SUMMARY: calendar-weighted mean of the robust daily NMI, see annual_summary; optional in v1 readers)
CELL = {"n_common": int, "nmi": {pair: {"median", "min", "max", "n", "values"}}, "stability": {layer: float | null}}. Bytes are deterministic (dumps()).
Announcement: the boolean `similarity_robust: true` of <dataset>/meta.json / manifest.json (merge_additive_flags.py --enable similarity_robust).
NMI is a similarity between partitions, never a measure of adequacy or quality.
"""
from __future__ import annotations

import datetime
import json
import math
import statistics

import numpy as np
import pandas as pd
from sklearn.metrics import normalized_mutual_info_score

import export
import gold

SCHEMA = "tfl.similarity-robust/1"
SCHEMA_VERSION = 1
PRODUCT = "community-similarity-robust"
FILE_NAME = "community-similarity-robust.json"
SEEDS = (42, 1, 2, 3, 4, 5)           # the reference seed first, then export.SIM_SEEDS
REFERENCE_SEED = 42
SCOPES = ["year", "day"]
STABILITY_FLAG = 0.85                     # a partition whose mean NMI to the other seeds is below this is flagged unstable (the frontend constant STABILITY_FLAG)
# Weekdays (Monday = 0) a day category stands for; the weight of a day category in an edition = the number of calendar days of that category in the edition's year.
DAY_WEEKDAYS = {"mtt": (0, 1, 2, 3), "mon": (0,), "twt": (1, 2, 3), "fri": (4,), "sat": (5,), "sun": (6,)}
WEIGHTS_BASIS = ("Calendar days of each day category in the calendar year of the NUMBAT edition (Mon-Thu = 4 weekdays, Monday, Tue-Thu, Friday, Saturday, Sunday as exported); "
                 "public holidays and the survey weeks are not excluded because the edition does not record them.")
LAYERS = [k for k, _ in export.SIM_LAYERS]
PAIRS = [f"{a}_{b}" for a, b in export.SIM_PAIRS]
NULL_SEMANTICS = ("null = no NMI for that seed or pair: a layer has no partition, fewer than two stations in common, or a layer with fewer than two communities on the common stations; "
                  "it is never zero and never imputed; null values are excluded from the median / min / max and from n; n = 0 gives null statistics")
CAVEATS = ["NMI is a similarity between partitions (how much two community structures agree), never a measure of adequacy, quality or correctness of either.",
           "The median is taken over 6 Louvain runs (seeds 42, 1, 2, 3, 4, 5); Louvain is a heuristic, so the figure is robust to a single unlucky run but is not exact.",
           "The spread is the minimum and maximum over the same runs, not a confidence interval.",
           "Year = every day type and period summed; day = all periods of one day type. Native period bands are not covered by this product."]
NOTE = "Bands (periods) are not covered: only the year and day scopes are computed with several seeds; the band NMI stays single-seed in community-similarity.json."


def _r4(x):
    return None if x is None else round(float(x), 4)


def partitions(rows: pd.DataFrame, seeds=SEEDS):
    """{seed: {station: community}} of one layer, or None when no graph can be built (same rule as export._sim_partition: summed weights > 0, at least two nodes). rows:
    origin_station_id, dest_station_id, value (the ORIGINAL weight per directed connection). The graph is built once and reused for every seed."""
    import networkx.algorithms.community as nxc
    base = rows.groupby(["origin_station_id", "dest_station_id"], as_index=False)["value"].sum()
    base = base[base["value"] > 0]
    if base.empty:
        return None
    G = gold._build_graph(base)
    if G is None or G.number_of_nodes() < 2:
        return None
    out = {}
    for s in seeds:
        out[s] = {n: i for i, nodes in enumerate(nxc.louvain_communities(G, weight="weight", seed=s)) for n in nodes}
    return out


def stability(parts: dict | None, seeds=SEEDS):
    """Mean NMI of the reference (seed 42) partition to the other seeds, rounded to 4 decimals (identical to export._sim_partition's `stability`); None without a partition."""
    if not parts:
        return None
    ref_seed = REFERENCE_SEED
    keys = sorted(parts[ref_seed])
    ref = [parts[ref_seed][k] for k in keys]
    runs = [normalized_mutual_info_score(ref, [parts[s][k] for k in keys], average_method="arithmetic") for s in seeds if s != ref_seed]
    return round(float(np.mean(runs)), 4)


def seed_nmi(labels: dict) -> tuple[dict, int]:
    """({pair: NMI | None}, n_common) of ONE seed from {layer: {station: community} | None}. The rule of export._sim_cell: the three layers must exist, the comparison runs on the stations
    present in the three partitions (>= 2), a layer with fewer than two communities there gives no NMI; arithmetic NMI rounded to 4 decimals."""
    ok = [k for k in LAYERS if labels.get(k)]
    common = set.intersection(*[set(labels[k]) for k in ok]) if ok else set()
    nmi = {p: None for p in PAIRS}
    if len(ok) == 3 and len(common) >= 2:
        keys = sorted(common)
        for a, b in export.SIM_PAIRS:
            la, lb = [labels[a][s] for s in keys], [labels[b][s] for s in keys]
            if len(set(la)) >= 2 and len(set(lb)) >= 2:
                nmi[f"{a}_{b}"] = _r4(normalized_mutual_info_score(la, lb, average_method="arithmetic"))
    return nmi, len(common)


def summarize(values: list) -> dict:
    """{"median", "min", "max", "n", "values"} of one pair over the seeds: statistics over the non-null values (the median of an even count = mean of the two middle values, rounded to 4 decimals)."""
    vals = [x for x in values if x is not None]
    if not vals:
        return {"median": None, "min": None, "max": None, "n": 0, "values": list(values)}
    return {"median": _r4(statistics.median(vals)), "min": min(vals), "max": max(vals), "n": len(vals), "values": list(values)}


def robust_cell(layer_rows: dict, seeds=SEEDS, struct_parts=None) -> dict:
    """One cell from {layer: rows | None}. `struct_parts` = the precomputed Structure partitions (static per mode) to reuse."""
    parts = {k: (struct_parts if k == "structure" and struct_parts is not None else (partitions(r, seeds) if r is not None and len(r) else None)) for k, r in layer_rows.items()}
    per_seed = [seed_nmi({k: (p[s] if p else None) for k, p in parts.items()}) for s in seeds]
    return {"n_common": per_seed[0][1],              # the station sets do not depend on the seed
            "nmi": {pair: summarize([ps[0][pair] for ps in per_seed]) for pair in PAIRS},
            "stability": {k: stability(parts[k], seeds) for k in LAYERS}}


def calendar_weights(year: int, days: list[str]) -> dict:
    """{day category: number of calendar days of that category in `year`} for the edition's day categories (leap years and the 53rd weekday included)."""
    d0, d1 = datetime.date(int(year), 1, 1), datetime.date(int(year), 12, 31)
    counts = [0] * 7
    for i in range((d1 - d0).days + 1):
        counts[(d0 + datetime.timedelta(days=i)).weekday()] += 1
    return {d: sum(counts[w] for w in DAY_WEEKDAYS[d]) for d in days}


def _pair_layers(pair: str) -> list[str]:
    a, b = pair.split("_")
    return [a, b]


def annual_summary(day_cells: dict, weights: dict, flag: float = STABILITY_FLAG) -> dict:
    """Calendar-weighted mean of the ROBUST daily NMI: per pair, SUM(w_d x median_d) / SUM(w_d over the days with a value). A day without a cell or without a value for the pair is EXCLUDED
    (never zero, never imputed) and reported with its reason; `coverage` = valid weight / total weight of the edition's declared days. `unstable_days` = valid days in which one of the two
    partitions has a stability below `flag` (the NMI of that day depends on the Louvain seed); `unstable_weight_share` = their share of the valid weight. Stability per layer: the
    calendar-weighted mean of the daily stabilities, the minimum and the days below the flag. The day medians are the 4-decimal values of the file; the result is rounded to 4 decimals."""
    total = sum(weights.values())
    nmi = {}
    for pair in PAIRS:
        used, excl, unstable, num, wsum, min_n = [], [], [], 0.0, 0, None
        for d, w in weights.items():
            c = day_cells.get(d)
            r = c["nmi"][pair] if c else None
            if c is None:
                excl.append({"day": d, "weight": w, "reason": "day not exported"})
            elif r["median"] is None:
                excl.append({"day": d, "weight": w, "reason": "no NMI for this pair in this day"})
            else:
                used.append(d); num += w * r["median"]; wsum += w
                min_n = r["n"] if min_n is None else min(min_n, r["n"])
                if any(c["stability"][k] is not None and c["stability"][k] < flag for k in _pair_layers(pair)):
                    unstable.append(d)
        uw = sum(weights[d] for d in unstable)
        nmi[pair] = {"value": _r4(num / wsum) if wsum else None, "weight_used": wsum, "weight_total": total, "coverage": _r4(wsum / total) if total else None,
                     "days_used": used, "days_excluded": excl, "min_seeds_per_day": min_n,
                     "unstable_days": unstable, "unstable_weight_share": _r4(uw / wsum) if wsum else None}
    stab = {}
    for layer in LAYERS:
        vals = [(weights[d], day_cells[d]["stability"][layer]) for d in weights if d in day_cells and day_cells[d]["stability"][layer] is not None]
        ws = sum(w for w, _ in vals)
        stab[layer] = {"value": _r4(sum(w * x for w, x in vals) / ws) if ws else None, "min": min((x for _, x in vals), default=None),
                       "days_below_flag": [d for d in weights if d in day_cells and day_cells[d]["stability"][layer] is not None and day_cells[d]["stability"][layer] < flag]}
    return {"statistic": "calendar-weighted mean of the robust daily NMI", "nmi": nmi, "stability": stab}


def build(v: export.Views, dataset: str, year: int, days: list[str], seeds=SEEDS) -> dict:
    """The document of one dataset from its Views `v` (same inputs, modes, day list and distance > 0 edge filter as export.community_similarity); {} without flows, trains or edges."""
    if v.flow is None or v.trains is None or v.edges is None:
        return {}
    cols = ["origin_station_id", "dest_station_id", "value"]
    weights = calendar_weights(year, days)
    cells: dict = {}
    for mode in export.MODES:
        e = v.edges[(v.edges["mode"] == mode) & (v.edges.distance_km > 0)]
        struct_rows = e.assign(value=(1.0 / e.distance_km).round(6))[cols]
        sp = partitions(struct_rows, seeds)
        flow = v.flow[v.flow["mode"] == mode].rename(columns={"passengers": "value"})
        trn = v.trains[v.trains["mode"] == mode].rename(columns={"trains": "value"})

        def cell(f, t):
            return robust_cell({"structure": struct_rows, "demand": f[cols] if len(f) else None, "service": t[cols] if len(t) else None}, seeds, struct_parts=sp)

        res = {"year": cell(flow, trn), "day": {}}
        for d in days:
            fd, td = flow[flow.day == d], trn[trn.day == d]
            if fd.empty and td.empty:
                continue
            res["day"][d] = cell(fd, td)
        res["summary"] = annual_summary(res["day"], weights)
        cells[mode] = res
    return {"meta": _meta(dataset, year, days, seeds), "cells": cells}


def _meta(dataset: str, year: int, days: list[str], seeds) -> dict:
    return {"schema": SCHEMA, "schema_version": SCHEMA_VERSION, "product": PRODUCT, "dataset": dataset, "year": int(year), "treatment": "absolute", "resolution": 1.0,
            "seeds": list(seeds), "reference_seed": REFERENCE_SEED, "statistic": "median", "scopes": list(SCOPES), "days": list(days), "layers": [{"id": k, "label": n} for k, n in export.SIM_LAYERS],
            "pairs": list(PAIRS), "spread": "min / max over the seeds", "stability": "as community-similarity.json: mean NMI of the layer's seed-42 partition to seeds 1..5",
            "periods": "not included", "calendar_weights": calendar_weights(year, days), "weights_basis": WEIGHTS_BASIS, "stability_flag": STABILITY_FLAG,
            "summary": "cells[mode].summary = calendar-weighted mean of the robust daily NMI (the headline annual figure); cells[mode].year = NMI of the Louvain partitions of the independent annual network (a separate analytical result)",
            "note": NOTE, "null_semantics": NULL_SEMANTICS, "caveats": CAVEATS}


def dumps(doc: dict) -> str:
    return json.dumps(doc, separators=(",", ":"), ensure_ascii=False, allow_nan=False) + "\n"


def release_entry() -> bool:
    """Additive manifest entry: the boolean `true` (the convention of period_distribution / operations_synthesis)."""
    return True
