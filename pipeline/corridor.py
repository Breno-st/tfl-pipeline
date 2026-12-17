"""Corridor indicators, HO-004: passenger intensity per scheduled train, passenger-distance activity and scheduled speed of every directed edge and period.
Pure pandas: runs locally on warehouse snapshots and in compute_gold mode=corridor; persisted in tfl.Fact_CorridorIndicator (sql/v2/17_disruption.sql).

Inputs (ORIGINAL, never min-max): the passengers p of the edge and the scheduled trains f of the edge, as the positive original weights of tfl.Fact_EdgeDisparity
(Demand kpi 4, Service kpi 7); the edge distance D (tfl.Dim_EdgeDataset); and, where the source has it, the scheduled segment time (tfl.Fact_LineEdge, 2019 only).
A source row exists only for a POSITIVE value, so an absent p or f means the source reports none.

  passengers_per_train  = p / f   only where f > 0. Passenger intensity per scheduled train PROXY: NOT occupancy, NOT load factor, NOT capacity utilisation.
                          f = 0 and p = 0 -> NOT_APPLICABLE (no row);  f = 0 and p > 0 -> DATA_SERVICE_INCONSISTENCY (no value). Division by zero is never replaced.
  passenger_km_per_hour = p * D / band hours   (p and D in consistent units; p is the passenger total of the period band, so the hourly average divides by the
                          operating hours of the band, counted from the operating-day quarter-hours of tfl.Dim_Slot).
  speed_kmh             = D / T * 60 with T the scheduled / modelled segment time of the FASTEST line (minutes). Scheduled, not observed running time: no real-time
                          performance is implied. INPUT_MISSING where the dataset has no segment time (every dataset after 2019).
The historical thesis 'Efficiency' composite is deliberately not computed here: see HO-004, COMPOSITE_INDICATOR_DECISION.

EXPORT-TIME COMPOSITE (owner request after HO-004). The earlier handoff HO-004 retired the thesis composite (components only). The owner has since asked for it explicitly as a LABELLED
composite SCREENING indicator, 'Distance-Speed-Weighted Passenger Intensity':

  composite_intensity I = (p / f) * D * v = p * D * v / f     v = D / (T_min / 60);  unit passenger * km^2 / (train * hour)

exactly as the formula: no normalisation, no rescaling, never called 'efficiency'. It is NOT stored in Fact_CorridorIndicator (the stored schema / CORRIDOR_COLS are unchanged):
it is derived at export time from the stored components by composite_intensity() / indicator_table() below and written by pipeline/export_corridor.py. The HO-004 caveats still stand: its
redundancy with passenger-km (Kendall tau-b about 0.83 for the printed historical KPI), and that it has no operational interpretation of its own: read it beside its components.
The hours cancel in p / f (both are totals of the same period band), so I does not depend on the band hours. Speed (hence I) exists for 2019 only: no later dataset has a segment time.
Segment times of the 2019 source are INTEGER minutes (0 for 9 rows, 8 zero distances): speeds are quantised and short segments are coarse.

Per-edge status rules (indicator_table), values are never imputed; None / NaN stays missing and a genuine 0 stays 0:
  p, f missing               -> INPUT_MISSING (ratio, composite)
  f = 0 and p = 0            -> NOT_APPLICABLE (ratio and composite; such an edge normally has no source row)
  f = 0 and p > 0            -> DATA_SERVICE_INCONSISTENCY (ratio and composite have NO value; no other formula is substituted; passenger-km and speed are unaffected)
  D missing / non finite / <0 -> DISTANCE_MISSING   (passenger-km, speed, composite)
  D = 0                      -> DISTANCE_ZERO       (probable interchange connector, flagged; passenger-km, speed, composite N/A; the ratio is unaffected)
  T missing or T <= 0        -> speed and composite N/A, speed status INPUT_MISSING (a distance problem is reported first when both apply)
composite_status is OK only when the ratio status and the speed status are both OK; otherwise it carries the first failing status (ratio first).
"""
from __future__ import annotations

import numpy as np
import pandas as pd

KPI_DEMAND, KPI_SERVICE = 4, 7
PRODUCT_VERSION = "outgoing-v1"
CORRIDOR_COLS = ["dataset_id", "mode_id", "day_code", "slot_id", "origin_station_id", "dest_station_id", "passengers", "trains", "period_hours",
                 "passengers_per_hour", "trains_per_hour", "passengers_per_train", "ppt_status", "distance_km", "passenger_km_per_hour", "time_min",
                 "speed_kmh", "speed_status"]


def period_hours(slots: pd.DataFrame) -> dict:
    """{period slot id: operating hours} = 0.25 h per operating-day quarter-hour that lies inside the period band (Dim_Slot minutes)."""
    per = slots[slots.granularity == "period"]
    q = slots[(slots.granularity == "qhr") & slots.in_operating_day.astype(bool)]
    return {int(r.slot_id): 0.25 * int(((q.start_min >= r.start_min) & (q.end_min <= r.end_min)).sum()) for r in per.itertuples()}


def corridor_indicators(disp: pd.DataFrame, edges: pd.DataFrame, slots: pd.DataFrame, dataset_id: str, line_times: pd.DataFrame | None = None) -> pd.DataFrame:
    """One row per directed edge, day and period slot (1..6) with a positive passenger or train value."""
    d = disp[(disp.product_version == PRODUCT_VERSION) & (disp.slot_id <= 6)]
    key = ["mode_id", "day_code", "slot_id", "origin_station_id", "dest_station_id"]
    p = d[d.kpi_id == KPI_DEMAND][key + ["weight_original"]].rename(columns={"weight_original": "passengers"})
    f = d[d.kpi_id == KPI_SERVICE][key + ["weight_original"]].rename(columns={"weight_original": "trains"})
    m = p.merge(f, on=key, how="outer")
    m["passengers"], m["trains"] = m.passengers.fillna(0.0), m.trains.fillna(0.0)          # absent = no positive value in the source
    hrs = period_hours(slots)
    m["period_hours"] = m.slot_id.map(hrs)
    m["passengers_per_hour"], m["trains_per_hour"] = m.passengers / m.period_hours, m.trains / m.period_hours
    ok = m.trains > 0
    m["passengers_per_train"] = np.where(ok, m.passengers / m.trains.where(ok, 1.0), np.nan)
    m["ppt_status"] = np.where(ok, "OK", np.where(m.passengers > 0, "DATA_SERVICE_INCONSISTENCY", "NOT_APPLICABLE"))
    m = m[m.ppt_status != "NOT_APPLICABLE"]
    m = m.merge(edges[["mode_id", "origin_station_id", "dest_station_id", "distance_km"]].drop_duplicates(), on=["mode_id", "origin_station_id", "dest_station_id"], how="left")
    m["passenger_km_per_hour"] = m.passengers_per_hour * m.distance_km
    if line_times is not None and len(line_times):
        t = line_times[line_times.time_min > 0].groupby(["mode_id", "origin_station_id", "dest_station_id"], as_index=False).time_min.min()
        m = m.merge(t, on=["mode_id", "origin_station_id", "dest_station_id"], how="left")
    else:
        m["time_min"] = np.nan
    has = m.time_min.notna() & m.distance_km.notna()
    m["speed_kmh"] = np.where(has, m.distance_km / m.time_min.where(has, 1.0) * 60.0, np.nan)
    m["speed_status"] = np.where(has, "OK", "INPUT_MISSING")
    m.insert(0, "dataset_id", dataset_id)
    return m[CORRIDOR_COLS].sort_values(["mode_id", "day_code", "slot_id", "origin_station_id", "dest_station_id"]).reset_index(drop=True)


# ── export-time indicators and per-edge statuses (additive; nothing above changes) ─────────────────────────────────────────────────────────────────────────────────────────────────

OK, NOT_APPLICABLE, DATA_SERVICE_INCONSISTENCY, INPUT_MISSING, DISTANCE_MISSING, DISTANCE_ZERO = ("OK", "NOT_APPLICABLE", "DATA_SERVICE_INCONSISTENCY", "INPUT_MISSING",
                                                                                                   "DISTANCE_MISSING", "DISTANCE_ZERO")
COMPOSITE_NAME = "Distance-Speed-Weighted Passenger Intensity"


def _f(x) -> np.ndarray:
    """float array; None and pd.NA become NaN (missing stays missing, 0 stays 0)."""
    return pd.to_numeric(pd.Series(np.atleast_1d(x) if not isinstance(x, pd.Series) else x), errors="coerce").to_numpy(dtype=float)


def speed_from(distance_km, time_min) -> np.ndarray:
    """v = D / (T_min / 60) km/h; NaN where D is missing / not positive-finite or T is missing / not positive."""
    d, t = _f(distance_km), _f(time_min)
    ok = np.isfinite(d) & (d > 0) & np.isfinite(t) & (t > 0)
    return np.where(ok, d / np.where(ok, t, 1.0) * 60.0, np.nan)


def composite_intensity(passengers, trains, distance_km, time_min) -> np.ndarray:
    """I = (p / f) * D * v = p * D * v / f, v = D / (T_min / 60): passenger * km^2 / (train * hour). Exactly the formula, no normalisation.
    p and f are totals (or rates) of the SAME period band, so the hours cancel. NaN wherever any input is missing or the value is undefined:
    f <= 0 (never replaced by another formula), D missing / <= 0, T missing / <= 0."""
    p, f, d = _f(passengers), _f(trains), _f(distance_km)
    v = speed_from(d, time_min)
    ok = np.isfinite(p) & np.isfinite(f) & (f > 0) & np.isfinite(v)
    return np.where(ok, (p / np.where(ok, f, 1.0)) * d * v, np.nan)


def indicator_table(passengers, trains, period_hours, distance_km, time_min) -> pd.DataFrame:
    """Vectorised four-indicator table of directed edges (one element per edge, day and period): passengers p and trains f are the original period-band TOTALS, period_hours the operating
    hours of the band, distance_km D, time_min T (scheduled segment time in minutes). Returns passengers_per_hour, trains_per_hour, passengers_per_train, passenger_km_per_hour,
    speed_kmh, composite_intensity and the four statuses (ppt_status, pk_status, speed_status, composite_status). Rules: see the module docstring."""
    p, f, h, d, t = _f(passengers), _f(trains), _f(period_hours), _f(distance_km), _f(time_min)
    pm, fm = ~np.isfinite(p), ~np.isfinite(f)
    hok = np.isfinite(h) & (h > 0)
    pph = np.where(np.isfinite(p) & hok, p / np.where(hok, h, 1.0), np.nan)
    tph = np.where(np.isfinite(f) & hok, f / np.where(hok, h, 1.0), np.nan)
    served = np.isfinite(f) & (f > 0)
    ratio = np.where(np.isfinite(p) & served, p / np.where(served, f, 1.0), np.nan)
    ppt = np.select([pm | fm, served, np.isfinite(p) & (p > 0)], [INPUT_MISSING, OK, DATA_SERVICE_INCONSISTENCY], NOT_APPLICABLE)
    dmiss = ~np.isfinite(d) | (d < 0)
    dzero = ~dmiss & (d == 0)
    dstat = np.select([dmiss, dzero], [DISTANCE_MISSING, DISTANCE_ZERO], OK)
    pk_ok = (dstat == OK) & np.isfinite(pph)
    pk = np.where(pk_ok, pph * d, np.nan)
    pk_status = np.where(dstat != OK, dstat, np.where(np.isfinite(pph), OK, INPUT_MISSING))
    tbad = ~np.isfinite(t) | (t <= 0)
    speed = speed_from(d, t)
    speed_status = np.where(dstat != OK, dstat, np.where(tbad, INPUT_MISSING, OK))
    comp = composite_intensity(p, f, d, t)
    comp_status = np.where(ppt != OK, ppt, speed_status)
    comp = np.where(comp_status == OK, comp, np.nan)
    return pd.DataFrame({"passengers_per_hour": pph, "trains_per_hour": tph, "passengers_per_train": ratio, "passenger_km_per_hour": pk, "speed_kmh": speed,
                         "composite_intensity": comp, "ppt_status": ppt.astype(object), "pk_status": pk_status.astype(object), "speed_status": speed_status.astype(object),
                         "composite_status": comp_status.astype(object)})
