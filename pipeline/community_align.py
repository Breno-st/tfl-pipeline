"""Align community labels (ids and colours) to one reference zoning.

Louvain numbers its communities arbitrarily, so the same zone got a different id, and therefore a different colour
on the maps, in every year, day type, period and KPI: partitions that agree at 80-100 % shared well under 20 % of
their ids. Every partition is relabelled to the reference zoning (community_reference.py): a community takes the id
of the reference zone it overlaps most (best one-to-one assignment, Hungarian), and a community with no clear match
(overlap below MIN_SHARE of its stations) gets a new id above the reference ids, largest first. The partitions
themselves are untouched, so every NMI is unchanged. Colours follow the id, as in gold.py."""
from __future__ import annotations

import numpy as np
import pandas as pd

from community_reference import REFERENCE

COMMUNITY_COLORS = [
    "#0019A8", "#E32017", "#FFD300", "#00782A", "#F3A9BB", "#A0A5A9",
    "#9B0056", "#000000", "#00A0E2", "#76D0BD", "#EE7C0E", "#6950A1",
    "#84B817", "#CD8B00", "#E86A10", "#00B2A9",
]
MIN_SHARE = 0.30     # a community needs this share of its stations inside the matched reference zone


def relabel(part: pd.Series, ref: dict) -> dict:
    """part: station -> raw community id. Returns {raw id: aligned id}."""
    from scipy.optimize import linear_sum_assignment
    sizes = part.value_counts()
    common = [s for s in part.index if s in ref]
    new_base = (max(ref.values()) + 1) if ref else 0
    if not common:
        order = sorted(sizes.index, key=lambda c: (-sizes[c], c))
        return {c: new_base + i for i, c in enumerate(order)}
    ct = pd.crosstab(part.loc[common], pd.Series({s: ref[s] for s in common}))
    r, c = linear_sum_assignment(-ct.values)
    mapping = {}
    for i, j in zip(r, c):
        raw, zone = ct.index[i], ct.columns[j]
        if ct.values[i, j] / sizes[raw] >= MIN_SHARE:
            mapping[raw] = int(zone)
    rest = sorted((x for x in sizes.index if x not in mapping), key=lambda x: (-sizes[x], x))
    for i, raw in enumerate(rest):
        mapping[raw] = new_base + i
    return mapping


def align(sc: pd.DataFrame) -> pd.DataFrame:
    """sc: the export view of Fact_StationCommunity (columns mode, kpi, method, day_code, slot_id, naptanid,
    community_id, community_color). Returns a copy with community_id / community_color aligned."""
    sc = sc.copy()
    new_id = sc["community_id"].astype("int64")
    for (mode, _kpi, _method, _day, _slot), g in sc.groupby(["mode", "kpi", "method", "day_code", "slot_id"], dropna=False):
        ref = REFERENCE.get(mode)
        if not ref:
            continue
        part = g.drop_duplicates("naptanid").set_index("naptanid")["community_id"]
        mp = relabel(part, ref)
        new_id.loc[g.index] = g["community_id"].map(mp).values
    sc["community_id"] = new_id
    sc["community_color"] = [COMMUNITY_COLORS[int(c) % len(COMMUNITY_COLORS)] for c in sc["community_id"]]
    return sc
