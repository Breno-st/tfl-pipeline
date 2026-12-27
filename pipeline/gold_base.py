"""
Gold base layer: the warehouse-shaped KPI rows every later step builds on (pure pandas/numpy, no Spark).
Part of the data-engineering code: `compute_gold.Notebook` modes compute / service / service19 / line_edge19 use it.

  edge_kpis     Fact_LinkLoad (line level) -> Fact_EdgeKpi rows (traffic, traffic x distance, quarter-hour traffic)
  service_kpis  line-level trains per directed pair -> Fact_EdgeKpi rows (KPI_SERVICE, 2019 only)
  service_input / loads_input   NUMBAT sheet rows (mode, slot_code) -> warehouse ids (mode_id, slot_id), failing loudly

The network-science algorithms (Disparity, GloSS, backbones, communities) live in `gold.py`, which re-exports this
module so existing imports (`import gold`) keep working; their maintained home is the analysis repository
(tfl-railway-analysis, package `tfl_analysis`).
"""
from __future__ import annotations

import numpy as np  # noqa: F401
import pandas as pd

KPI_TRAFFIC, KPI_TRAFFIC_DISTANCES, KPI_DISTANCE = 4, 5, 6      # tfl.Dim_KPI
KPI_SERVICE = 7                                                # trains per directed pair, 2019 only (sql/v2/13)
PERIOD_SLOTS = [1, 2, 3, 4, 5, 6]                              # tfl.Dim_Slot periods; QHR = 101..196
EDGE = ["dataset_id", "mode_id", "origin_station_id", "dest_station_id"]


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


