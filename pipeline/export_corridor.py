"""Corridor-indicators static export (additive product, NOT part of export.requests() / path() / compute(); the frozen 2019 export and the 754-response parity are untouched).
Pure pandas, computed from the warehouse SNAPSHOT tables (the same inputs as pipeline/corridor.py: Fact_EdgeDisparity original weights, EdgeDistance, Dim_Slot, Fact_LineEdge).

Four edge-level indicators per DIRECTED station-to-station connection (directions are never merged), per dataset, mode, day type and native period
(Morning = NUMBAT 'Early', AM Peak, Midday, PM Peak, Evening, Late):
  passengers_per_train   R  = p / f                  passengers per scheduled train (ratio of the period totals; the hours cancel). NOT occupancy, NOT load factor.
  passenger_km_per_hour  PK = p * D                  p = passengers per hour, D = distance in km
  speed_kmh              v  = D / (T_min / 60)       scheduled segment time of the fastest line, 2019 only (no later dataset has a segment time)
  composite_intensity    I  = (p / f) * D * v        'Distance-Speed-Weighted Passenger Intensity', passenger-km2/(train-hour); a labelled composite SCREENING indicator,
                                                     requested by the owner after HO-004 retired the thesis composite; no normalisation, never 'efficiency'. The HO-004 retirement
                                                     note and its redundancy with passenger-km (tau-b about 0.83) still stand as caveats.
Statuses and the zero / missing rules: pipeline/corridor.py (indicator_table). null = undefined or missing, never zero and never imputed; 0 is a real zero.

Files (under <root>/<dataset>/, schema tfl.corridor/1): corridor-<day>-<mode>.json, day = the dataset's own lower-case day code (mtt, mon, twt, fri, sat, sun), mode in tube | overground | dlr.
Every file is {"meta", "columns", "rows"} with positional rows sorted by period slot, source, target; bytes are deterministic (dumps()).
Announcement: the `corridor` entry of <dataset>/meta.json / manifest.json = {"schema_version": 1, "files": {file name: rows}} (release_entry; written by merge_additive_flags.py).
"""
from __future__ import annotations

import json
import math

import numpy as np
import pandas as pd

import corridor as cr

SCHEMA = "tfl.corridor/1"
SCHEMA_VERSION = 1
PRODUCT = "corridor-indicators"
MODES = ["tube", "overground", "dlr"]
PERIODS = ["Morning", "AM Peak", "Midday", "PM Peak", "Evening", "Late"]
COLUMNS = ["period", "source", "target", "passengers", "trains", "period_hours", "passengers_per_hour", "trains_per_hour", "distance_km", "time_min", "passengers_per_train",
           "passenger_km_per_hour", "speed_kmh", "composite_intensity", "ppt_status", "pk_status", "speed_status", "composite_status"]
STATUS_COLS = ["ppt_status", "pk_status", "speed_status", "composite_status"]
NUMERIC_COLS = [c for c in COLUMNS if c not in ("period", "source", "target") + tuple(STATUS_COLS)]

UNITS = {"passengers_per_hour": "passengers/hour", "trains_per_hour": "trains/hour", "distance_km": "km", "time_min": "minutes", "passengers_per_train": "passengers/train",
         "passenger_km_per_hour": "passenger-km/hour", "speed_kmh": "km/hour", "composite_intensity": "passenger-km2/(train-hour)"}
FORMULAS = {"passengers_per_train": "p / f  (passengers per hour / scheduled trains per hour = total passengers / total trains of the same period; the hours cancel)",
            "passenger_km_per_hour": "p * D  (p = passengers per hour, D = distance in km)",
            "speed_kmh": "v = D / (T / 60)  (D in km, T = scheduled segment time in minutes)",
            "composite_intensity": "I = (p / f) * D * v = p * D * v / f  (no normalisation)"}
STATUS_BY_COLUMN = {
    "ppt_status": {"OK": "trains > 0: the ratio is defined (0 when no passengers)", "DATA_SERVICE_INCONSISTENCY": "passengers > 0 but no scheduled train: no value, no substitute formula",
                   "NOT_APPLICABLE": "no passengers and no trains (normally no source row)", "INPUT_MISSING": "passengers or trains missing"},
    "pk_status": {"OK": "defined", "DISTANCE_MISSING": "no distance for the connection", "DISTANCE_ZERO": "distance 0 (probable interchange connector): flagged, not valued",
                  "INPUT_MISSING": "passengers missing"},
    "speed_status": {"OK": "defined", "INPUT_MISSING": "no scheduled segment time (every dataset after 2019, or time missing / 0)", "DISTANCE_MISSING": "no distance for the connection",
                     "DISTANCE_ZERO": "distance 0 (probable interchange connector): flagged, not valued"},
    "composite_status": {"OK": "ratio and speed both defined", "DATA_SERVICE_INCONSISTENCY": "no train for the passengers", "NOT_APPLICABLE": "no passengers and no trains",
                         "INPUT_MISSING": "missing passengers, trains or segment time", "DISTANCE_MISSING": "no distance for the connection",
                         "DISTANCE_ZERO": "distance 0 (probable interchange connector)"}}
CAVEATS = ["Frequency is scheduled service intensity, not capacity: passengers per train is a passenger-intensity proxy, NOT occupancy, load factor or crowding.",
           "Speed is the SCHEDULED segment time of the fastest line (2019 source, integer minutes: quantised, coarse for short segments); no observed running time or performance is implied.",
           "The composite (Distance-Speed-Weighted Passenger Intensity) is not an efficiency and has no operational optimum: a labelled screening indicator, redundant with passenger-km to a large "
           "degree (tau-b about 0.83 for the historical KPI); read it beside its components. Its earlier retirement (HO-004) still stands as a caveat.",
           "Exploratory descriptive indicators of model-derived NUMBAT quantities per directed connection: no capacity study, no forecast, no investment statement."]
STATUSES = {"OK": "computed", "NOT_APPLICABLE": "no passengers and no trains (normally no source row)",
            "DATA_SERVICE_INCONSISTENCY": "passengers > 0 but no scheduled train: ratio and composite have no value, no substitute formula",
            "INPUT_MISSING": "a required input is missing (passengers, trains, or the scheduled segment time: every dataset after 2019 has none)",
            "DISTANCE_MISSING": "no distance for the connection", "DISTANCE_ZERO": "distance 0 (probable interchange connector): flagged, not valued"}
NULL_SEMANTICS = "null = undefined or missing (see the status columns); it is never zero and never imputed; 0 is a real zero"


def _v(x):
    if x is None or x is pd.NA:
        return None
    if isinstance(x, (np.integer,)):
        return int(x)
    if isinstance(x, (np.floating, float)):
        return None if not math.isfinite(float(x)) else float(x)
    return x


def file_name(day: str, mode: str) -> str:
    return f"corridor-{day.lower()}-{mode}.json"


def edge_table(t: dict, dataset_id: str) -> pd.DataFrame:
    """The per-edge indicator rows of one dataset (snapshot tables dict) with mode / day / period names and the indicator_table columns. Nothing is filtered but the NOT_APPLICABLE edges
    (no passenger and no train) that corridor_indicators already drops."""
    slots, modes = t["Dim_Slot"], t["Dim_Mode"]
    ci = cr.corridor_indicators(t["Fact_EdgeDisparity"], t["EdgeDistance"], slots, dataset_id, t.get("Fact_LineEdge"))
    key = ["mode_id", "day_code", "slot_id", "origin_station_id", "dest_station_id"]
    assert not ci.duplicated(key).any(), "corridor rows are not unique per directed edge, day and period"
    ind = cr.indicator_table(ci.passengers, ci.trains, ci.period_hours, ci.distance_km, ci.time_min)
    out = pd.DataFrame({"mode": ci.mode_id.map(dict(zip(modes.mode_id, modes["mode"]))).to_numpy(), "day": ci.day_code.str.lower().to_numpy(), "slot": ci.slot_id.to_numpy(),
                        "period": ci.slot_id.map(dict(zip(slots.slot_id, slots.code))).to_numpy(), "source": ci.origin_station_id.astype(str).to_numpy(),
                        "target": ci.dest_station_id.astype(str).to_numpy(), "passengers": ci.passengers.to_numpy(), "trains": ci.trains.to_numpy(),
                        "period_hours": ci.period_hours.to_numpy(), "distance_km": ci.distance_km.to_numpy(), "time_min": ci.time_min.to_numpy()})
    for c in ind.columns:
        out[c] = ind[c].to_numpy()
    return out


def _meta(dataset: str, year: int, day: str, mode: str, hours: dict, has_time: bool) -> dict:
    m = {"schema": SCHEMA, "schema_version": SCHEMA_VERSION, "product": PRODUCT, "dataset": dataset, "year": int(year), "day": day, "mode": mode,
         "period_hours": hours, "periods": PERIODS, "grain": "one row per DIRECTED connection (source > target) x native period; opposite directions are separate rows",
         "units": UNITS, "formulas": FORMULAS,
         "composite": {"name": cr.COMPOSITE_NAME, "role": "labelled composite screening indicator (owner request); not an efficiency; not stored in the warehouse, derived from the components",
                       "formula": FORMULAS["composite_intensity"]},
         "time_source": "scheduled fastest-line segment time" if has_time else None,
         "time_note": ("2019 source segment times are integer minutes (a few are 0): speeds are quantised" if has_time else
                       "this dataset has no scheduled segment time: time_min, speed_kmh and composite_intensity are null (speed_status INPUT_MISSING)"),
         "passengers_trains": "passengers and trains are the ORIGINAL totals of the period band (all lines of the directed pair summed); per-hour columns divide by period_hours",
         "statuses": STATUSES, "status_columns": STATUS_BY_COLUMN, "null_semantics": NULL_SEMANTICS, "caveats": CAVEATS, "status_note": "exploratory"}
    return m


def build(t: dict, dataset_id: str, days: list[str]) -> dict[str, dict]:
    """{file name: document} for every day (lower-case dataset day codes, in `days` order) and mode that has rows."""
    year = int(t["Dim_Dataset"].set_index("dataset_id").loc[dataset_id, "year"]) if "Dim_Dataset" in t else 2000 + int(dataset_id[3:])
    hours = cr.period_hours(t["Dim_Slot"])
    names = dict(zip(t["Dim_Slot"][t["Dim_Slot"].granularity == "period"].slot_id, t["Dim_Slot"][t["Dim_Slot"].granularity == "period"].code))
    ph = {names[s]: h for s, h in sorted(hours.items())}
    e = edge_table(t, dataset_id)
    has_time = bool(e.time_min.notna().any())
    docs = {}
    for day in days:
        for mode in MODES:
            s = e[(e.day == day.lower()) & (e["mode"] == mode)]
            if not len(s):
                continue
            s = s.sort_values(["slot", "source", "target"], kind="mergesort")
            cols = s[COLUMNS]
            rows = [[_v(x) for x in r] for r in cols.itertuples(index=False, name=None)]
            docs[file_name(day, mode)] = {"meta": _meta(dataset_id, year, day.lower(), mode, ph, has_time), "columns": list(COLUMNS), "rows": rows}
    return docs


def dumps(doc: dict) -> str:
    return json.dumps(doc, separators=(",", ":"), ensure_ascii=False, allow_nan=False) + "\n"


def release_entry(docs: dict[str, dict]) -> dict:
    """Additive manifest entry (`corridor`): {"schema_version": 1, "files": {file name: row count}} (frontend reads manifest.datasets[i].corridor.files)."""
    return {"schema_version": SCHEMA_VERSION, "files": {k: len(v["rows"]) for k, v in sorted(docs.items())}}
