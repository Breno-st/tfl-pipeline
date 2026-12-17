"""
Static JSON export of the TfL page data, one dataset at a time (pure pandas/scipy/sklearn, no Spark) —
used by `export_static.Notebook` and runnable locally (scripts/export_local.py).

Each endpoint function is a port of the matching bt-bck route (bt-bck/app/routers/tfl.py) and
returns the exact JSON shape the frontend already consumes (bt-bck/app/models.py field order).
The inputs are pandas frames with the columns of the tfl views (sql/v2/04_views.sql), built by
`views()` from the warehouse tables of one dataset. Legacy quirks are kept on purpose (2019 must
match the golden baseline bt-bck/regression/baseline_2019): e.g. `timeseries` also lists the QHR
slots and `edge-ranking` mixes period and QHR rows.

File layout under <root>/<dataset_id>/ (day = native day code, lower case):
  meta.json                                   dataset entry of the manifest
  stations.json, community-nmi-vs-infra.json, community-moves.json, traffic-distribution.json,
  robustness-efficiency.json
  community-similarity.json                   (datasets with raw flows AND trains: NMI 3 x 3 between the Structure, Demand and Service
                                               Louvain partitions per mode, weight treatment and scope year / day / time band)
  community-nmi-service-vs-traffic.json       (datasets with the Service perspective, kpi "service": every year; plus
                                               service-distribution.json (trains per connection, Raw + Disparity),
                                               <day>/backbone/<period>-service-<method>.json (3 methods),
                                               <day>/backbone-day/service-{disparity,sorted}.json (15-min slots),
                                               <day>/<mode>/period-correlation/{period,qhr}-{weight,disparity}-service.json (Raw and Disparity rankings),
                                               <day>/<mode>/edge-ranking/service.json, communities/<mode>-service-louvain.json)
  assortativity.json                          (datasets with tfl.Fact_Assortativity rows: 2019)
  communities/<mode>-<kpi>-<method>.json       community-dendrogram/<mode>-<kpi>.json
  backbone/distance-<method>.json             (time-invariant)
  <day>/timeseries.json, <day>/station-activity-day.json, <day>/station-activity/<period>.json
  <day>/backbone/<period>-<kpi>-<method>.json, <day>/backbone-day/<kpi>-<method>.json
  <day>/<mode>/qhr-timeseries.json, <day>/<mode>/community-nmi-<method>.json
  <day>/<mode>/edge-ranking/<kpi>.json
  <day>/<mode>/period-correlation/<granularity>-<method>-<kpi>.json
  <day>/<mode>/period-cross-correlation/<granularity>-<method_a>-<kpi_a>-<method_b>-<kpi_b>.json
"""
from __future__ import annotations

import math

import numpy as np
import pandas as pd

import gold
from community_align import align as align_communities
from scipy import stats
from sklearn.metrics import normalized_mutual_info_score

PERIODS = ["Morning", "AM Peak", "Midday", "PM Peak", "Evening", "Late"]
_PERIOD_ORDER = {p: i + 1 for i, p in enumerate(PERIODS)}

# The six NUMBAT periods as VERIFIED in E-008 / ADR-003 (INVARIANTS "Time"; numbat.BAND_QHR; sql/v2/02_seed_reference.sql Dim_Slot): the native period name, the
# first and last quarter-hour index it covers (0 = 05:00, 96 slots) and its clock range. The duration is DERIVED from the slots (4 per hour), never typed in:
# 2, 3, 6, 3, 3 and 7 hours = 24. Late crosses midnight (22:00 -> 05:00 of the next morning) and stays in the day-type record of the evening that precedes it.
PERIOD_DEFS = [
    {"period": "Morning", "qhr_first": 0,  "qhr_last": 7,  "start": "05:00", "end": "07:00"},
    {"period": "AM Peak", "qhr_first": 8,  "qhr_last": 19, "start": "07:00", "end": "10:00"},
    {"period": "Midday",  "qhr_first": 20, "qhr_last": 43, "start": "10:00", "end": "16:00"},
    {"period": "PM Peak", "qhr_first": 44, "qhr_last": 55, "start": "16:00", "end": "19:00"},
    {"period": "Evening", "qhr_first": 56, "qhr_last": 67, "start": "19:00", "end": "22:00"},
    {"period": "Late",    "qhr_first": 68, "qhr_last": 95, "start": "22:00", "end": "05:00"},
]
PERIOD_HOURS = {d["period"]: (d["qhr_last"] - d["qhr_first"] + 1) / 4 for d in PERIOD_DEFS}      # {"Morning": 2.0, ..., "Late": 7.0}
_PERIOD_HOURS = {"Morning": 6, "AM Peak": 8, "Midday": 12, "PM Peak": 17, "Evening": 20, "Late": 22}
_RANK_SORT_COL = {"weight": "sorted_rnk", "sorted": "sorted_rnk", "disparity": "alpha_rnk",
                  "gloss": "gloss_alpha_rnk"}
MODES = ["tube", "overground", "dlr"]
DAY_ORDER = ["mtt", "mon", "twt", "fri", "sat", "sun"]
DAY_LABEL = {"mtt": "weekday", "mon": "monday", "twt": "tuesday-thursday", "fri": "friday",
             "sat": "saturday", "sun": "sunday"}          # legacy `day` field of edge-ranking rows
BACKBONE_METHODS = ["disparity", "gloss", "sorted"]
CORR_METHODS = ["weight", "disparity", "gloss", "sorted"]
COMMUNITY_METHODS = ["louvain", "spectral"]


def _make_qhr_slots() -> list[str]:
    slots, m = [], 5 * 60
    for _ in range(96):
        s, e = m % 1440, (m + 15) % 1440
        slots.append(f"{s // 60:02d}{s % 60:02d}-{e // 60:02d}{e % 60:02d}")
        m += 15
    return slots


QHR_SLOTS = _make_qhr_slots()
_QHR_ORDER = {s: i for i, s in enumerate(QHR_SLOTS)}
QHR_ACTIVE = QHR_SLOTS[:78]


def _sig(x, digits=6):
    """Round to significant digits, not decimal places: a normalised traffic value of 0.00014 (a link with
    ~16 passengers in a period, against ~80 000 on the busiest) must not round to 0 in the export."""
    x = float(x)
    return float(f"{x:.{digits}g}") if x else 0.0


def _v(x):
    """NULL-safe scalar (pandas NaN → None, numpy → python)."""
    if x is None or (isinstance(x, float) and x != x) or x is pd.NA:
        return None
    return x.item() if hasattr(x, "item") else x


def slug(text: str) -> str:
    return str(text).lower().replace(" ", "-")


# ── Views (sql/v2/04_views.sql) ─────────────────────────────────────────────

class Views:
    """tfl view frames for one dataset. `t` = warehouse tables already filtered on dataset_id:
    Fact_EdgeRanking, Fact_StationActivity, Fact_StationCommunity, Fact_Community,
    Fact_CommunityDendrogram, EdgeKpiQhr (Fact_EdgeKpi QHR rows summed per mode/day/slot/kpi),
    Dim_Station, Dim_Slot, Dim_Mode, Dim_KPI; optional Bridge_DatasetStation (the dataset's stations), and optional
    Fact_EdgeDisparity (ADR-002: the corrected outgoing Disparity of Demand and Service, product_version outgoing-v1)."""

    def __init__(self, t: dict[str, pd.DataFrame], frozen: bool = False, legacy_parity: bool = False):
        self.tables = t                   # the warehouse tables as given (operations-synthesis reads Fact_EdgeDisparity / Fact_StationCommunity / Fact_Community unmerged)
        self.frozen = bool(frozen)        # legacy frozen dataset (nbt19): its baseline endpoints keep the LEGACY Disparity
        # LEGACY COMPATIBILITY (HO-003): reproduce the immutable golden baseline (bt-bck/regression/baseline_2019) byte-for-byte in value.
        # It is the output of the legacy bt-bck API: fixed-decimal rounding of kpiValue / edge-ranking traffic / backbone-day sig and w,
        # no comet fields, and the community rows the API read BEFORE the 2026-11-09 recomputation (preserved in tfl.Bak_nbt19_*, shipped
        # in the snapshot as Legacy_*). Only the explicit parity path (scripts/export_local.py --parity) enables it; never the public export
        # and never a current (outgoing-v1) product.
        self.legacy_parity = bool(legacy_parity)
        if self.legacy_parity and not self.frozen:
            raise ValueError("legacy_parity is defined for the frozen legacy dataset (nbt19) only")
        if self.legacy_parity and not all(k in t for k in ("Legacy_StationCommunity", "Legacy_Community", "Legacy_CommunityDendrogram")):
            raise ValueError("legacy_parity needs the preserved legacy community rows (Legacy_StationCommunity / Legacy_Community / "
                             "Legacy_CommunityDendrogram = tfl.Bak_nbt19_*) in the snapshot")
        st = t["Dim_Station"][["station_id", "name", "lat", "lon"]]
        slot = t["Dim_Slot"][["slot_id", "code", "granularity"]]
        mode = t["Dim_Mode"][["mode_id", "mode"]]
        kpi = t["Dim_KPI"][["kpi_id", "kpi"]]

        def stations(prefix):
            return st.rename(columns={"station_id": f"{prefix}_station_id", "name": f"{prefix}_name",
                                      "lat": f"{prefix}_lat", "lon": f"{prefix}_lon"})

        def day(s):
            return s.str.lower().where(s.notna(), "all")

        er = (t["Fact_EdgeRanking"].merge(stations("origin")).merge(stations("dest"))
              .merge(slot, on="slot_id", how="left").merge(mode).merge(kpi))
        er["origin_naptanid"], er["dest_naptanid"] = er.origin_station_id, er.dest_station_id
        er["day"] = day(er.day_code)
        er["period"] = er.code.where(er.code.notna(), "all")
        self.er = er
        # ADR-002: the corrected Disparity (Demand kpi 'traffic', Service kpi 'service') comes from its own table, never from the
        # legacy alpha columns of Fact_EdgeRanking. `disp_kpis`: KPIs whose Disparity is the corrected product; `disp_retired`:
        # KPIs without any Disparity in current generation (distance, traffic_distances, the 2019 operations KPIs). A frozen
        # dataset (nbt19) keeps the legacy Disparity of its baseline endpoints (traffic and the retired KPIs); its Service uses the
        # corrected product. Without the table (not yet migrated) everything stays legacy.
        self.disp = None
        self.disp_kpis: frozenset = frozenset()
        self.disp_retired: frozenset = frozenset()
        self._disp_idx: dict = {}
        dis = t.get("Fact_EdgeDisparity")
        if dis is not None and len(dis):
            dis = dis[dis.product_version == gold.DISPARITY_PRODUCT_VERSION]
        if dis is not None and len(dis):
            dis = dis.merge(slot, on="slot_id", how="left").merge(mode).merge(kpi)
            dis["day"] = dis.day_code.str.lower()
            dis["period"] = dis.code
            self.disp = dis
            self.disp_kpis = frozenset(dis.kpi.unique()) - (frozenset({"traffic"}) if self.frozen else frozenset())
            if not self.frozen:
                self.disp_retired = frozenset({"traffic_distances", "distance", "efficiencies", "distress"})
        self.has_service = bool((er.kpi == "service").any())     # Service perspective (2019): sql/v2/13_service_nbt19.sql

        sa = (t["Fact_StationActivity"].merge(st).merge(slot).merge(mode)
              .rename(columns={"station_id": "naptanid", "code": "period"}))
        sa["day"] = sa.day_code.str.lower()
        self.sa = sa

        lp = self.legacy_parity
        com = t["Legacy_Community" if lp else "Fact_Community"].rename(columns={"size": "community_size", "color": "community_color"})
        keys = ["community_id", "mode_id", "kpi_id", "method", "day_code", "slot_id"]
        sc = t["Legacy_StationCommunity" if lp else "Fact_StationCommunity"].copy()
        for f in (sc, com):                  # NULL-safe join keys (the view uses IS NULL pairs)
            f["day_code"] = f["day_code"].fillna("all")
            f["slot_id"] = f["slot_id"].fillna(-1)
        sc = (sc.merge(st).merge(mode).merge(kpi).merge(slot, on="slot_id", how="left")
              .merge(com[keys + ["community_size", "community_color"]], on=keys, how="left")
              .rename(columns={"station_id": "naptanid"}))
        sc["day"] = sc.day_code.str.lower()
        sc["period"] = sc.code.where(sc.code.notna(), "all")
        # same zone = same id and colour in every year, day, period and KPI; the legacy parity path keeps the labels exactly as stored
        self.sc = sc if lp else align_communities(sc)

        cd = (t["Legacy_CommunityDendrogram" if lp else "Fact_CommunityDendrogram"].merge(mode).merge(kpi).merge(slot, on="slot_id", how="left"))
        cd["day"] = day(cd.day_code)
        cd["period"] = cd.code.where(cd.code.notna(), "all")
        self.cd = cd

        scope = t.get("Bridge_DatasetStation")
        self.scope = None if scope is None else (
            t["Dim_Station"][["station_id", "name", "lat", "lon", "mode_id"]]
            .merge(scope[["station_id"]].drop_duplicates()).merge(mode)
            .rename(columns={"station_id": "naptanid"}))

        etd = t.get("EdgeTrafficDay")      # passengers per directed connection and day, all edges
        self.etd = None
        if etd is not None:
            etd = etd.merge(mode)
            etd["day"] = etd.day_code.str.lower()
            self.etd = etd

        esd = t.get("EdgeServiceDay")      # trains per directed connection and day (Service perspective), all edges
        self.esd = None
        if esd is not None and len(esd):
            esd = esd.merge(mode)
            esd["day"] = esd.day_code.str.lower()
            self.esd = esd

        asr = t.get("Fact_Assortativity")      # degree / strength assortativity per mode, day, period (optional)
        self.assort = None
        if asr is not None and len(asr):
            asr = asr.merge(mode).merge(kpi).merge(slot, on="slot_id", how="left")
            asr["day"] = asr.day_code.str.lower()
            self.assort = asr

        ed = t.get("EdgeDistance")      # distance (km) per directed connection: the Structure layer's weights, optional
        self.edges = None
        if ed is not None and len(ed):
            self.edges = ed.merge(mode)

        flow = t.get("RawPeriodFlow")      # raw passengers per directed pair, day and period (all lines summed), optional
        self.flow = None
        if flow is not None and len(flow):
            flow = (flow.merge(slot[["slot_id", "code"]], on="slot_id").merge(mode)
                    .rename(columns={"code": "period", "value": "passengers"}))
            flow["day"] = flow.day_code.str.lower()
            self.flow = flow

        trn = t.get("RawPeriodTrains")      # raw trains per directed pair, day and period (Service perspective, 2019), optional
        self.trains = None
        if trn is not None and len(trn):
            trn = (trn.merge(slot[["slot_id", "code"]], on="slot_id").merge(mode)
                   .rename(columns={"code": "period", "value": "trains"}))
            trn["day"] = trn.day_code.str.lower()
            self.trains = trn

        ekq = t["EdgeKpiQhr"].merge(slot).merge(mode).merge(kpi)
        ekq["day"] = ekq.day_code.str.lower()
        self.ekq = ekq.sort_values("slot_id")

    def disp_lookup(self, day: str, period: str, kpi: str) -> dict:
        """{(mode, origin, destination): corrected Disparity row} of one family (day type, period or quarter-hour code, KPI)."""
        key = (day, period, kpi)
        if key not in self._disp_idx:
            d = self.disp[(self.disp.day == day) & (self.disp.period == period) & (self.disp.kpi == kpi)]
            self._disp_idx[key] = {(m, o, x): r for m, o, x, r in
                                   zip(d["mode"], d.origin_station_id, d.dest_station_id, d.itertuples())}
        return self._disp_idx[key]


def _disp_mode(v: Views, kpi: str) -> str:
    """'current' = the ADR-002 corrected product, 'retired' = no Disparity in current generation, 'legacy' = the legacy alpha
    (frozen nbt19 baseline endpoints, or a dataset whose corrected product has not been loaded)."""
    if kpi in v.disp_kpis:
        return "current"
    if kpi in v.disp_retired:
        return "retired"
    return "legacy"


def _i(x):
    """NULL-safe int (pandas NA / NaN / None -> None)."""
    x = _v(x)
    return None if x is None else int(x)


# ── Endpoints (ports of bt-bck/app/routers/tfl.py) ──────────────────────────

def stations(v: Views, frozen: bool = False):
    """Stations of the dataset. Legacy (frozen 2019): stations with activity rows, as the API listed them.
    2020+: the dataset's station scope — incl. stations whose counts sit on their complex (Monument, whose
    entries/exits are reported on Bank) and therefore have no activity rows of their own."""
    src = v.sa if frozen or v.scope is None else v.scope
    g = src[src.naptanid.notna()].groupby(["naptanid", "name", "lat", "lon"], as_index=False)["mode"].min()
    return [{"id": r.naptanid, "name": r.name, "lat": float(r.lat), "lng": float(r.lon),
             "line": r.mode or "Unknown", "zone": 0} for r in g.itertuples()]


def timeseries(v: Views, day: str):
    s = v.sa[v.sa.day == day].groupby("period")["entries"].sum()
    pts = [{"hour": _PERIOD_HOURS.get(p, 0), "value": float(val), "label": p} for p, val in s.items()]
    return sorted(pts, key=lambda p: (_PERIOD_ORDER.get(p["label"], 99), _QHR_ORDER.get(p["label"], 0)))


def qhr_timeseries(v: Views, day: str, mode: str, kpi: str = "traffic"):
    r = v.ekq[(v.ekq.day == day) & (v.ekq["mode"] == mode) & (v.ekq.kpi == kpi)]
    return [{"slot": c, "value": float(val or 0)} for c, val in zip(r.code, r.value)]


# Days a day type stands for in a typical week: Mon–Thu (≤ 2021) is four days; from 2022 Monday and Tuesday–Thursday are 1 + 3.
DAY_WEIGHT = {"mtt": 4, "mon": 1, "twt": 3, "fri": 1, "sat": 1, "sun": 1}


def _connections(g: pd.DataFrame, gloss: bool = True) -> list[list[float]]:
    """One row per physical connection of a mode: [traffic, None, α GloSS] ([trains, None] without GloSS). `g`: origin_station_id,
    dest_station_id, value (passengers or trains, directed); the two directions of a pair merge (value summed, the smaller GloSS α
    kept, as the distance export does). ADR-002: the old Disparity α of this distribution (directions merged, in+out degree) is
    retired, so the Disparity slot is null and nothing is regenerated in its place; GloSS is unchanged."""
    g = g[g["value"] > 0]
    if g.empty:
        return []
    f = g[["origin_station_id", "dest_station_id", "value"]]
    if gloss:
        f = gold.gloss_filter(f)
    lo = f.origin_station_id.where(f.origin_station_id < f.dest_station_id, f.dest_station_id)
    hi = f.dest_station_id.where(f.origin_station_id < f.dest_station_id, f.origin_station_id)
    agg = {"v": ("value", "sum")} | ({"s": ("gloss_alpha", "min")} if gloss else {})
    u = f.assign(a=lo + "|" + hi).groupby("a").agg(**agg)
    if not gloss:
        return [[round(float(x)), None] for x in u.v]
    return [[round(float(x)), None, round(float(s), 4)] for x, s in zip(u.v, u.s)]


def traffic_distribution(v: Views, days: list[str]):
    """Distribution of the traffic over the connections: {day: {mode: [[traffic, α Disparity, α GloSS], …]}}. Traffic is
    the passengers on the connection over a typical day of the day type (the raw quarter-hour counts summed over the
    day); the key "week" is the typical week (day types weighted by DAY_WEIGHT). The page draws it like the edge
    distance distribution: share of the connections by traffic and by α."""
    # every edge of the dataset: the edge KPIs, not the rankings (the migrated 2019 rankings cover only part of the edges)
    keys = ["mode", "origin_station_id", "dest_station_id"]
    daily = {d: v.etd[v.etd.day == d].groupby(keys, as_index=False)["value"].sum() for d in days}
    week = pd.concat([daily[d].assign(value=daily[d].value * DAY_WEIGHT.get(d, 1)) for d in days], ignore_index=True)
    week = week.groupby(keys, as_index=False)["value"].sum()
    out = {}
    for key, g in [*daily.items(), ("week", week)]:
        out[key] = {m: _connections(g[g["mode"] == m]) for m in MODES}
    return out


def service_distribution(v: Views, days: list[str]):
    """Distribution of the train frequency over the connections: {day: {mode: [[trains, α Disparity], …]}}, as
    traffic_distribution but for the Service perspective (Raw trains and Disparity only, no GloSS). Trains are those on the
    connection over a typical day of the day type (the raw quarter-hour counts summed over the day, every line); "week" is the
    typical week (DAY_WEIGHT). Datasets with the Service perspective only."""
    if v.esd is None:
        return {}
    keys = ["mode", "origin_station_id", "dest_station_id"]
    daily = {d: v.esd[v.esd.day == d].groupby(keys, as_index=False)["value"].sum() for d in days}
    week = pd.concat([daily[d].assign(value=daily[d].value * DAY_WEIGHT.get(d, 1)) for d in days], ignore_index=True)
    week = week.groupby(keys, as_index=False)["value"].sum()
    return {key: {m: _connections(g[g["mode"] == m], gloss=False) for m in MODES} for key, g in [*daily.items(), ("week", week)]}


PERIOD_DISTRIBUTION_SCHEMA = "period-distribution-v1"
# RELEASE GATE (fail-closed code constant). History: closed by the owner decision of 2026-12-04 until the period-level Demand GloSS was validated. RELEASED 2026-12-06 after
# scripts/test_period_gloss.py (all seven datasets: coverage of every (day, period, mode) family, every alpha a finite proportion in [0, 1], the stored value equal to the daily
# algorithm gold.gloss_filter run on the family's raw period weights, no daily value substituted, daily distributions unchanged, deterministic).
# While this constant is True the Demand layer carries gloss = {"released": true, "status": "RELEASED"} and the alpha slot of every Demand row holds the GloSS alpha of the
# (day, period, mode) family computed from THAT family's period edge weights and null model (the smaller alpha of the two directions of a physical connection, as for the daily
# distribution). Set to False it reverts to the closed state: no alpha computed, every slot an explicit null (never 0), status RELEASE_GATED. There is no parameter, request key,
# environment variable or notebook argument that changes it: it is a reviewed code change of this line (scripts/test_period_distribution.py, group G, guards that).
PERIOD_GLOSS_RELEASE = True


def _period_connections(g: pd.DataFrame, hours: float, gloss: bool, keys_out: list | None = None) -> list[list]:
    """One row per PHYSICAL connection of a mode in one (day, period): [average per hour, null, (GloSS α,) period total]. Same construction as
    `_connections` (directed rows with value > 0, the two directions of a pair added, the Disparity slot null because ADR-002 retired the old one, GloSS α =
    the smaller of the two directions'), but the value is the original period total divided by the verified duration (ADR-003) and the original total is kept
    as the LAST element. The first three positions equal the daily distribution's, so a page can draw both with the same code. Totals keep 3 decimals (the
    raw-flow convention) instead of the daily distribution's integer rounding, so the hourly rate is not degraded for the 2-hour Morning period. Connections with
    a zero total are omitted (as the daily distribution does). `connections_in_network - connections` counts the CONNECTIONS WITHOUT A POSITIVE EXPORTED VALUE in the family: a
    verified zero total and a connection with no source record at all cannot be told apart (the raw period tables hold no zero rows), so they are never classified as verified
    zero-flow connections."""
    g = g[g["value"] > 0]
    if g.empty:
        return []
    f = g[["origin_station_id", "dest_station_id", "value"]]
    values = bool(gloss and PERIOD_GLOSS_RELEASE)       # fail-closed: the alpha is computed only when the release gate is open
    if values:
        f = gold.gloss_filter(f)
    lo = f.origin_station_id.where(f.origin_station_id < f.dest_station_id, f.dest_station_id)
    hi = f.dest_station_id.where(f.origin_station_id < f.dest_station_id, f.origin_station_id)
    agg = {"v": ("value", "sum")} | ({"s": ("gloss_alpha", "min")} if values else {})
    u = f.assign(a=lo + "|" + hi).groupby("a").agg(**agg).sort_index()      # sorted by connection key: deterministic
    if keys_out is not None:        # the connection key of each returned row, in row order (lets a parallel per-connection array be aligned)
        keys_out.extend(u.index)
    out = []
    for i, x in enumerate(u.v):
        total = float(x)
        row = [round(total / hours, 4), None]
        if gloss:       # the column exists for Demand; gated, its value is an explicit null (never 0): see PERIOD_GLOSS_RELEASE
            row.append(round(float(u.s.iloc[i]), 4) if values else None)
        out.append(row + [round(total, 3)])
    return out


PERIOD_DISPARITY_RULE = ("outgoing-v1 (ADR-002) of the directed edge in this (day, period), computed from the period edge weights of the origin's outgoing distribution "
                         "(Fact_EdgeDisparity, slot = period); of the two directed edges of a physical connection the smaller alpha is kept (as for GloSS and distance); a direction "
                         "that is NOT_TESTABLE (out-degree <= 1) is ignored; null = neither direction is testable (never 0)")


def _period_disparity_alphas(v: Views, kpi: str, day: str, period: str, mode: str, keys: list[str]) -> list | None:
    """Disparity alpha (outgoing-v1) per physical connection of one (day, period, mode) family, parallel to the family's `rows` (same order as `keys`).
    The alphas are READ from the corrected product tfl.Fact_EdgeDisparity (period slots 1-6), which was computed from exactly the period edge weights
    of `RawPeriodFlow` / `RawPeriodTrains` - never from the aggregate distribution. None = no Disparity row exists for the family (the key is then
    omitted, nothing is imputed). A connection with no TESTABLE direction has a null alpha."""
    if getattr(v, "disp", None) is None:
        return None
    d = v.disp[(v.disp.day == day) & (v.disp.period == period) & (v.disp.kpi == kpi) & (v.disp["mode"] == mode) & (v.disp.granularity == "period")]
    if d.empty:
        return None
    t = d[d.disparity_status == "TESTABLE"]
    lo = t.origin_station_id.where(t.origin_station_id < t.dest_station_id, t.dest_station_id)
    hi = t.dest_station_id.where(t.origin_station_id < t.dest_station_id, t.origin_station_id)
    best = t.assign(a=lo + "|" + hi).groupby("a").alpha_out.min()
    return [round(float(best[k]), 6) if k in best.index else None for k in keys]


def _network_connections(v: Views) -> dict[str, int | None]:
    """Physical connections (the two directions of a pair = one) of each mode in the dataset's network (EdgeDistance); None when the table is absent."""
    if v.edges is None:
        return {m: None for m in MODES}
    e = v.edges
    lo = e.origin_station_id.where(e.origin_station_id < e.dest_station_id, e.dest_station_id)
    hi = e.dest_station_id.where(e.origin_station_id < e.dest_station_id, e.origin_station_id)
    n = e.assign(a=lo + "|" + hi).groupby("mode")["a"].nunique()
    return {m: int(n.get(m, 0)) for m in MODES}


def operations_synthesis(v: Views, days: list[str], year: int | None = None):
    """I6H: `operations-synthesis.json` (schema operations-synthesis-v1) = Demand-Service alignment, community alignment and strict-denominator leakage per
    (mode, day, period), plus persistent / period-specific divergence. Built by pipeline/operations_synthesis.py from the warehouse tables (outgoing-v1 Disparity,
    Louvain partitions); additive, nothing existing is read back or changed. Requires the corrected Disparity table; never imputes."""
    import operations_synthesis as ops          # lazy: needs scipy / scikit-learn (crosslayer.py), absent in the minimal export environment
    t = v.tables
    if v.disp is None or "Fact_EdgeDisparity" not in t:
        raise ValueError("operations-synthesis needs the corrected Disparity table (Fact_EdgeDisparity, outgoing-v1)")
    kpi = dict(zip(t["Dim_KPI"].kpi_id, t["Dim_KPI"].kpi))
    ds = t["Fact_EdgeRanking"].dataset_id.iloc[0]
    return ops.build(t["Fact_EdgeDisparity"], t["Fact_StationCommunity"], t["Fact_Community"], kpi, t["Dim_Station"], ds, int(year))


def period_distribution(v: Views, days: list[str], year: int | None = None):
    """Distribution of Passenger Demand and Service Provision over the physical connections, per native day type and period, as AVERAGE HOURLY values
    (ADR-003, E-008; increment 6D-1). Source: `RawPeriodFlow` (passengers) and `RawPeriodTrains` (trains) = the RAW count per directed pair, every line summed,
    on the dataset's edges, per (day, period) - never a min-max KPI. Nothing is calculated across days or periods and nothing is imputed:
      * a (layer, day, period, mode) with at least one source record is {"available": true, "connections": n, "connections_in_network": N, "rows": [...]};
      * one without any record is {"available": false}: UNAVAILABLE, never an empty distribution or a zero (an unsupported day type is simply not a key);
      * a layer the dataset does not have (no RawPeriodTrains) is absent from `layers`.
    Layout: {"schema", "dataset_year", "periods": [{period, start, end, hours, qhr_first, qhr_last, crosses_midnight}], "layers": {layer: {unit_hourly,
    unit_total, columns, data: {day: {period: {mode: {...}}}}}}}. Returns {} when there is no passenger source (the endpoint is then not planned)."""
    if v.flow is None:
        return {}
    network = _network_connections(v)
    sources = [("demand", v.flow, "passengers", True, "passengers per hour", "passengers")]
    if v.trains is not None:
        sources.append(("service", v.trains, "trains", False, "trains per hour", "trains"))
    layers = {}
    for layer, src, col, gloss, unit_h, unit_t in sources:
        data: dict = {}
        has_disparity = False
        for d in days:
            sd = src[src.day == d]
            data[d] = {}
            for pd_ in PERIOD_DEFS:
                p = pd_["period"]
                sp = sd[sd.period == p]
                data[d][p] = {}
                for m in MODES:
                    g = sp[sp["mode"] == m]
                    if g.empty:
                        data[d][p][m] = {"available": False}
                        continue
                    keys: list[str] = []
                    rows = _period_connections(g.assign(value=g[col]), PERIOD_HOURS[p], gloss, keys)
                    data[d][p][m] = {"available": True, "connections": len(rows), "connections_in_network": network[m], "rows": rows}
                    alphas = _period_disparity_alphas(v, "traffic" if layer == "demand" else "service", d, p, m, keys) if rows else None
                    if alphas is not None:
                        assert len(alphas) == len(rows)
                        data[d][p][m]["disparity_alpha"] = alphas
                        has_disparity = True
        layers[layer] = {"unit_hourly": unit_h, "unit_total": unit_t,
                         "columns": ["average_per_hour", "disparity_alpha_retired"] + (["gloss_alpha"] if gloss else []) + ["period_total"]}
        if gloss:       # explicit state of the period-level GloSS alpha of this layer (a null alpha slot is then "gated", not "no value")
            layers[layer]["gloss"] = ({"released": True, "status": "RELEASED"} if PERIOD_GLOSS_RELEASE else {"released": False, "status": "RELEASE_GATED"})
        if has_disparity:   # additive (schema stays period-distribution-v1): a per-connection array `disparity_alpha` parallel to `rows` in every family that has one
            layers[layer]["disparity"] = {"product_version": gold.DISPARITY_PRODUCT_VERSION, "rule": PERIOD_DISPARITY_RULE}
        layers[layer]["data"] = data
    return {"schema": PERIOD_DISTRIBUTION_SCHEMA, "dataset_year": year,
            "periods": [{"period": d["period"], "start": d["start"], "end": d["end"], "hours": PERIOD_HOURS[d["period"]],
                         "qhr_first": d["qhr_first"], "qhr_last": d["qhr_last"], "crosses_midnight": d["period"] == "Late"} for d in PERIOD_DEFS],
            "layers": layers}


def station_activity(v: Views, day: str, period: str, granularity: str = "period"):
    gran = "qhr" if granularity == "qhr" else "period"
    r = v.sa[(v.sa.day == day) & (v.sa.period == period) & (v.sa.granularity == gran)]
    g = r.groupby("naptanid")[["entries", "exits"]].sum()
    return [{"id": i, "entries": float(e or 0), "exits": float(x or 0)} for i, e, x in
            zip(g.index, g.entries, g.exits)]


def station_activity_day(v: Views, day: str):
    r = v.sa[(v.sa.day == day) & (v.sa.granularity == "qhr")]
    g = r.groupby(["naptanid", "period"], as_index=False)[["entries", "exits"]].sum()
    pos, n = {s: i for i, s in enumerate(QHR_ACTIVE)}, len(QHR_ACTIVE)
    series: dict[str, tuple[list[int], list[int]]] = {}
    for sid, slot, e, x in zip(g.naptanid, g.period, g.entries, g.exits):
        p = pos.get(slot)
        if not sid or p is None:
            continue
        entries, exits = series.setdefault(sid, ([0] * n, [0] * n))
        entries[p], exits[p] = round(float(e or 0)), round(float(x or 0))
    return {"slots": QHR_ACTIVE,
            "stations": [{"id": s, "entries": e, "exits": x} for s, (e, x) in series.items()]}


def backbone(v: Views, day: str, period: str, kpi: str, method: str, granularity: str = "period"):
    er = v.er
    disp = _disp_mode(v, kpi) if method == "disparity" else "n/a"
    if disp == "retired":          # ADR-002: no Disparity for this KPI in current generation
        return []
    if kpi == "distance":
        rows = er[er.kpi == "distance"]
    else:
        rows = er[(er.day == day) & (er.period == period) & (er.kpi == kpi) & (er.granularity == granularity)]
    if rows.empty:
        return []
    look = v.disp_lookup(day, period, kpi) if disp == "current" else None
    w_max = float(rows.norm_weight.fillna(0).max()) or 1.0
    out = []
    for r in rows.itertuples():
        nw, a, ga, kv = _v(r.norm_weight), _v(r.alpha), _v(r.gloss_alpha), _v(r.kpi_value)
        extra = {}
        if method == "gloss":
            sig = max(0.0, 1.0 - (ga if ga is not None else 1.0))
        elif method == "sorted":
            sig = (nw if nw is not None else 0.0) / w_max
        elif look is not None:
            # ADR-002 corrected Disparity: significance = 1 - alpha_out for TESTABLE edges; None (never 0) for NOT_TESTABLE edges
            # and for edges outside the Disparity universe (no positive weight in this family)
            d = look.get((r.mode, r.origin_station_id, r.dest_station_id))
            a = _v(d.alpha_out) if d is not None else None
            sig = _v(d.disparity_significance) if d is not None else None
            # an edge of the Raw grid with no row in the Disparity product is outside the positive universe: NOT_ELIGIBLE
            # (reason NON_POSITIVE_WEIGHT); it keeps its Raw row but has no alpha, significance or Disparity rank
            extra = {"disparity_status": _v(d.disparity_status) if d is not None else gold.LR_NOT_ELIGIBLE,
                     "disparity_not_testable_reason": _v(d.disparity_not_testable_reason) if d is not None else gold.LR_REASON_NON_POSITIVE,
                     "disparity_rank": _i(d.disparity_rank) if d is not None else None}
        else:
            sig = max(0.0, 1.0 - (a if a is not None else 1.0))
        item = {"source": r.origin_naptanid, "target": r.dest_naptanid, "mode": r.mode,
                "weight": ((nw or 0) / w_max) * 100, "significance": sig, "alpha": a, "gloss_alpha": ga,
                "kpiValue": (round(float(kv), 4) if v.legacy_parity else _sig(kv)) if kv is not None else None,   # legacy API: round(kpi_value, 4)
                "sourceLat": float(r.origin_lat), "sourceLng": float(r.origin_lon),
                "targetLat": float(r.dest_lat), "targetLng": float(r.dest_lon)}
        item.update(extra)
        out.append(item)
    return out


def _comet_basis(r, method: str) -> float | None:
    """The quantity a comet value is built from, per method: Sorted = raw passengers of the 15-min link, Disparity /
    GloSS = significance 1 − α (α = the filter's p-value). None / ≤ 0 means "no signal" (value 0)."""
    if method == "sorted":
        return _v(r.kpi_value)
    a = _v(r.gloss_alpha) if method == "gloss" else _v(r.alpha)
    return None if a is None else 1.0 - a


def _traffic_pools(rows, pos, method: str, basis=None) -> dict[str, np.ndarray]:
    """Sorted positive basis values per mode over the whole operating day (every active slot, every link).
    Comet value `c` = percentile rank of a link-slot in this pool (2026-11-11): the strongest reads 1, the weakest 0,
    colours spread evenly, like the percentile the static arrows show for Sorted. A linear min-max left most Sorted
    comets white (74 % of Tube link-slots < 0.1) because a few commuter peaks stretched the scale. The pool spans the
    day, not one slot, so a busy slot is still darker than a quiet one. Same definition for the three methods."""
    pools: dict[str, list[float]] = {}
    for r in rows.itertuples():
        x = basis(r) if basis else _comet_basis(r, method)
        if r.period in pos and x is not None and x > 0:
            pools.setdefault(r.mode, []).append(x)
    return {m: np.sort(np.asarray(xs, dtype=float)) for m, xs in pools.items()}


LOG_ALPHA_CAP = 3   # GloSS log scale only: α = 10^-3 reads 1 (the Disparity -log10(α)/3 series is retired, ADR-002)


def _log_scales(rows, pos, method: str, basis=None) -> dict[str, float]:
    """Sorted only: per mode, ln(1 + busiest 15-min link of the day), the constant that maps it to 1. Disparity and
    GloSS need none (their log scale has a fixed cap)."""
    best: dict[str, float] = {}
    if method != "sorted":
        return best
    for r in rows.itertuples():
        x = basis(r) if basis else _comet_basis(r, method)
        if r.period in pos and x is not None and x > 0:
            best[r.mode] = max(best.get(r.mode, 0.0), math.log1p(x))
    return best


def _log_value(r, method: str, scale: float, sig: float | None = None) -> float:
    """Comet value `l`, 0 … 1. Sorted: ln(1 + passengers) / ln(1 + busiest link of the mode over the day); the log lifts the quiet
    links of a heavy-tailed count (a PRESENTATION transformation of the Raw magnitude). GloSS: -log10(alpha) / LOG_ALPHA_CAP, unchanged.
    Disparity (ADR-002): NO logarithm; the value is the significance itself (`sig` = disparity_significance = 1 - alpha_out for the
    current product, 1 - alpha for a legacy frozen dataset), the retired -log10(alpha)/3 series is gone."""
    if method == "sorted":
        x = _v(r.kpi_value)
        return min(1.0, math.log1p(x) / scale) if scale > 0 and x is not None and x > 0 else 0.0
    if method == "disparity":
        return min(1.0, sig) if sig is not None and sig > 0 else 0.0
    a = _v(r.gloss_alpha)
    return min(1.0, -math.log10(a) / LOG_ALPHA_CAP) if a is not None and 0.0 < a < 1.0 else 0.0


def _percentile_rank(pool: np.ndarray, x: float) -> float:
    """Average-rank percentile of x in the sorted pool, 0 (lowest) … 1 (highest); ties share their mean rank."""
    n = len(pool)
    if n < 2:
        return 1.0
    lo, hi = np.searchsorted(pool, x, "left"), np.searchsorted(pool, x, "right")
    return float((lo + hi - 1) / (2.0 * (n - 1)))


def backbone_day(v: Views, day: str, kpi: str, method: str):
    er = v.er
    disp = _disp_mode(v, kpi) if method == "disparity" else "n/a"
    if disp == "retired":          # ADR-002: no Disparity for this KPI in current generation
        return {"slots": QHR_ACTIVE, "edges": []}
    rows = er[(er.day == day) & (er.kpi == kpi) & (er.granularity == "qhr")]
    pos, n = {s: i for i, s in enumerate(QHR_ACTIVE)}, len(QHR_ACTIVE)
    traffic = kpi == "traffic" and not v.legacy_parity     # legacy parity: the baseline has no comet fields and 4 / 2-decimal rounding

    def disparity_sig(r):
        """Significance of a Disparity row: current product = disparity_significance (None for NOT_TESTABLE / outside the
        universe, never 0); legacy frozen = 1 - alpha."""
        if disp == "current":
            d = v.disp_lookup(day, r.period, kpi).get((r.mode, r.origin_station_id, r.dest_station_id))
            return None if d is None else _v(d.disparity_significance)
        a = _v(r.alpha)
        return None if a is None else 1.0 - a

    basis = disparity_sig if method == "disparity" else None
    # Comets (traffic, every method) get two day-wide values per mode, c = percentile rank and l = the Raw log scale (Sorted),
    # the GloSS log scale or, for Disparity, the significance itself (no logarithm); sig / w (arrows, backbone filter) stay per slot.
    pools = _traffic_pools(rows, pos, method, basis) if traffic else {}
    log_scale = _log_scales(rows, pos, method, basis) if traffic else {}
    w_max = [0.0] * n
    for p, nw in zip(rows.period, rows.norm_weight):
        i = pos.get(p)
        if i is not None:
            w_max[i] = max(w_max[i], _v(nw) or 0.0)
    edges: dict[tuple[str, str], dict] = {}
    for r in rows.itertuples():
        i = pos.get(r.period)
        if i is None:
            continue
        e = edges.setdefault((r.origin_naptanid, r.dest_naptanid),
                             {"mode": r.mode, "sig": [-1.0] * n, "w": [0.0] * n, "c": [0.0] * n, "l": [0.0] * n})
        wn = (_v(r.norm_weight) or 0.0) / (w_max[i] or 1.0)
        sg = None
        if method == "sorted":
            s = wn
        elif method == "disparity" and disp == "current":
            sg = disparity_sig(r)
            s = max(0.0, sg) if sg is not None else -1.0   # NOT_TESTABLE / outside the universe: no significance (-1 = no value), never 0
        elif method == "disparity":                      # legacy frozen dataset: the baseline arrow significance, exactly as before
            a = _v(r.alpha)
            s = max(0.0, 1.0 - (a if a is not None else 1.0))
            sg = None if a is None else 1.0 - a
        else:
            a = _v(r.gloss_alpha)
            s = max(0.0, 1.0 - (a if a is not None else 1.0))
        if traffic:   # significant digits: a quiet link must not round to 0 (see _sig)
            e["sig"][i], e["w"][i] = (_sig(s) if s >= 0 else s), _sig(wn * 100)
        else:
            e["sig"][i] = round(s, 4) if s >= 0 else s
            e["w"][i] = round(wn * 100, 2)
        if traffic:
            x = basis(r) if basis else _comet_basis(r, method)
            e["c"][i] = round(_percentile_rank(pools[r.mode], x), 4) if x is not None and x > 0 and r.mode in pools else 0.0
            e["l"][i] = round(_log_value(r, method, log_scale.get(r.mode, 0.0), sg), 4)
    out = []
    for (s, t), e in edges.items():
        item = {"source": s, "target": t, "mode": e["mode"], "sig": e["sig"], "w": e["w"]}
        if traffic:
            item["c"], item["l"] = e["c"], e["l"]   # comet values (0 … 1): percentile rank over the mode's day | log scale (Raw, GloSS) or significance (Disparity)
        out.append(item)
    return {"slots": QHR_ACTIVE, "edges": out}


def _rank_rows(v: Views, day, kpi, mode, granularity):
    er = v.er
    gran = "qhr" if granularity == "qhr" else "period"
    return er[(er.day == day) & (er.kpi == kpi) & (er["mode"] == mode) & (er.granularity == gran)], gran


def _pivot(rows, col, gran):
    df = rows[["origin_station_id", "dest_station_id", "period", col]].copy()
    df["edge"] = df.origin_station_id.astype(str) + "_" + df.dest_station_id.astype(str)
    df = df.drop_duplicates(subset=["edge", "period"])
    pivot = df.pivot(index="edge", columns="period", values=col)
    order = QHR_SLOTS if gran == "qhr" else PERIODS
    return pivot.reindex(columns=[c for c in order if c in pivot.columns])


def _rank_pivot(v: Views, day, kpi, mode, granularity, method):
    """(rank pivot edge x period, granularity) of one method; None = nothing to correlate. The current Disparity rank is the ADR-002
    rank of the TESTABLE edges (NOT_TESTABLE and absent edges are missing values); a retired KPI has no Disparity; every other
    method, and a legacy frozen dataset, use the legacy ranking columns."""
    gran = "qhr" if granularity == "qhr" else "period"
    if method == "disparity":
        md = _disp_mode(v, kpi)
        if md == "retired":
            return None, gran
        if md == "current":
            d = v.disp[(v.disp.day == day) & (v.disp.kpi == kpi) & (v.disp["mode"] == mode) & (v.disp.granularity == gran)]
            return (None if d.empty else _pivot(d, "disparity_rank", gran)), gran
    rows, gran = _rank_rows(v, day, kpi, mode, granularity)
    if rows.empty:
        return None, gran
    return _pivot(rows, _RANK_SORT_COL.get(method, "alpha_rnk"), gran), gran


def period_correlation(v: Views, day, granularity, method, kpi, mode):
    pivot, _ = _rank_pivot(v, day, kpi, mode, granularity, method)
    if pivot is None:
        return []
    # pairwise complete observations: for the corrected Disparity only edges TESTABLE in both periods enter a coefficient
    return pivot.astype(float).corr(method="kendall").fillna(0).round(4).values.tolist()


def period_cross_correlation(v: Views, day, granularity, method_a, kpi_a, method_b, kpi_b, mode):
    piv_a, gran = _rank_pivot(v, day, kpi_a, mode, granularity, method_a)
    piv_b, _ = _rank_pivot(v, day, kpi_b, mode, granularity, method_b)
    if piv_a is None or piv_b is None:
        return []
    order = QHR_SLOTS if gran == "qhr" else PERIODS
    periods = [c for c in order if c in piv_a.columns and c in piv_b.columns]
    n = len(periods)
    matrix = [[0.0] * n for _ in range(n)]
    for i, p1 in enumerate(periods):
        for j, p2 in enumerate(periods):
            both = pd.concat([piv_a[p1], piv_b[p2]], axis=1).dropna()
            if len(both) < 2:
                continue
            tau, _ = stats.kendalltau(both.iloc[:, 0], both.iloc[:, 1])
            matrix[i][j] = round(float(tau) if not pd.isna(tau) else 0.0, 4)
    return matrix


def robustness_efficiency(v: Views, days: list[str]):
    """Backbone comparison, robustness vs efficiency: {method: {mode: [[τ per day type] per period]}}. Each cell is the Kendall
    τ between the robustness ranking (Sorted on the distress KPI: the shortest paths already embed the network structure)
    and the efficiency ranking (Disparity or GloSS on the efficiencies KPI) of the same connections in one day type and
    period; rank 1 is the most relevant connection in both. The diagonal of `period_cross_correlation`, for every day type.
    Operations datasets only (2019)."""
    out: dict = {}
    for method in ("disparity", "gloss"):
        out[method] = {}
        for mode in MODES:
            cols = []
            for day in days:
                ra, gran = _rank_rows(v, day, "distress", mode, "period")
                rb, _ = _rank_rows(v, day, "efficiencies", mode, "period")
                col = [0.0] * len(PERIODS)
                if not ra.empty and not rb.empty:
                    pa = _pivot(ra, _RANK_SORT_COL["sorted"], gran)
                    pb = _pivot(rb, _RANK_SORT_COL[method], gran)
                    for i, period in enumerate(PERIODS):
                        if period in pa.columns and period in pb.columns:
                            both = pd.concat([pa[period], pb[period]], axis=1).dropna()
                            if len(both) >= 2:
                                tau, _ = stats.kendalltau(both.iloc[:, 0], both.iloc[:, 1])
                                col[i] = round(float(tau) if not pd.isna(tau) else 0.0, 4)
                cols.append(col)
            out[method][mode] = [[cols[d][i] for d in range(len(days))] for i in range(len(PERIODS))]
    return out


def assortativity(v: Views):
    """Newman assortativity of the undirected network of each mode (merged directions and lines):
    {"traffic": {mode: {day: {period: cell}}}, "distance": {mode: cell}} with
    cell = {"degree": r of the degrees (topology), "strength": r of the strengths (sum of incident weights),
    "nodes", "edges"}. Traffic graphs: weight = passengers summed over lines and both directions (one graph per
    day type and period, edges without traffic removed); distance graph: weight = 1/D. 2019 only for now."""
    def cell(r):
        return {"degree": _v(r.r_degree), "strength": _v(r.r_strength),
                "nodes": int(r.n_nodes), "edges": int(r.n_edges)}

    a = v.assort
    out: dict = {"traffic": {}, "distance": {}}
    for mode in MODES:
        m = a[a["mode"] == mode]
        for r in m[m["kpi"] == "distance"].itertuples():
            out["distance"][mode] = cell(r)
        days: dict = {}
        for r in m[m["kpi"] == "traffic"].sort_values("slot_id").itertuples():
            days.setdefault(r.day, {})[r.code] = cell(r)
        out["traffic"][mode] = dict(sorted(days.items(), key=lambda kv: DAY_ORDER.index(kv[0])))
    return out


def distance_rankings_undirected(v: Views) -> pd.DataFrame:
    """tfl.vw_DistanceRankingsUndirected."""
    d = v.er[v.er.kpi == "distance"]
    keep = d.origin_name < d.dest_name
    c = pd.DataFrame({
        "node_a": d.origin_name.where(keep, d.dest_name), "node_b": d.dest_name.where(keep, d.origin_name),
        "naptanid_a": d.origin_naptanid.where(keep, d.dest_naptanid),
        "naptanid_b": d.dest_naptanid.where(keep, d.origin_naptanid),
        "mode": d["mode"], "kpi_value": d.kpi_value, "alpha": d.alpha, "gloss_alpha": d.gloss_alpha})
    g = c.groupby(["node_a", "node_b", "naptanid_a", "naptanid_b", "mode"], as_index=False).agg(
        distance_km=("kpi_value", "max"), alpha=("alpha", "min"), gloss_alpha=("gloss_alpha", "min"))
    by = g.groupby("mode")
    # SQL Server RANK(): NULLs sort lowest → last in DESC, first in ASC (2019 has NULL km for Northern pairs)
    g["sorted_rnk"] = by.distance_km.rank(method="min", ascending=False, na_option="bottom").astype(int)
    g["alpha_rnk"] = by.alpha.rank(method="min", na_option="top").astype(int)
    g["gloss_rnk"] = by.gloss_alpha.rank(method="min", na_option="top").astype(int)
    return g


def edge_ranking(v: Views, day, kpi, mode, year):
    day_type = DAY_LABEL[day]
    md = _disp_mode(v, kpi)
    if kpi == "distance":
        if not hasattr(v, "_dist"):
            v._dist = distance_rankings_undirected(v)
        rows = v._dist[v._dist["mode"] == mode].sort_values(["sorted_rnk", "node_a", "node_b"])
        res = [{"origStation": r.node_a or "", "destStation": r.node_b or "",
                "origNaptanid": r.naptanid_a or "", "destNaptanid": r.naptanid_b or "",
                "year": year, "day": day_type, "interval": "all",
                "traffic": round(float(_v(r.distance_km) or 0), 4),
                "sortedRank": int(r.sorted_rnk), "disparityRank": int(r.alpha_rnk), "glossRank": int(r.gloss_rnk),
                "alpha": round(float(r.alpha), 4) if _v(r.alpha) is not None else None,
                "glossAlpha": round(float(r.gloss_alpha), 4) if _v(r.gloss_alpha) is not None else None}
               for r in rows.itertuples() if r.node_a]
        if md == "retired":          # ADR-002: no Disparity for distance in current generation
            for item in res:
                item["disparityRank"], item["alpha"] = None, None
        return res
    er = v.er
    cols = ["origin_naptanid", "dest_naptanid", "origin_name", "dest_name", "period", "norm_weight",
            "alpha", "gloss_alpha", "sorted_rnk", "alpha_rnk", "gloss_alpha_rnk"]
    rows = (er[(er.day == day) & (er.kpi == kpi) & (er["mode"] == mode)][cols].drop_duplicates()
            .sort_values(["origin_name", "dest_name", "period"]))
    out = []
    for r in rows.itertuples():
        if not r.origin_name:
            continue
        item = {"origStation": r.origin_name or "", "destStation": r.dest_name or "",
                "origNaptanid": r.origin_naptanid or "", "destNaptanid": r.dest_naptanid or "",
                "year": year, "day": day_type, "interval": r.period or "",
                "traffic": round(float(_v(r.norm_weight) or 0), 4) if v.legacy_parity else _sig(_v(r.norm_weight) or 0),   # legacy API: round(norm_weight, 4)
                "sortedRank": int(_v(r.sorted_rnk) or 0), "disparityRank": int(_v(r.alpha_rnk) or 0),
                "glossRank": int(_v(r.gloss_alpha_rnk) or 0),
                "alpha": round(float(r.alpha), 4) if _v(r.alpha) is not None else None,
                "glossAlpha": round(float(r.gloss_alpha), 4) if _v(r.gloss_alpha) is not None else None}
        if md == "current":
            # ADR-002 contract: the rank is the TESTABLE-only rank (null for NOT_TESTABLE, never 0 or 1); alpha_out and the significance
            # are rounded only here, in the presentation layer, after the rank was fixed on the exact values
            d = v.disp_lookup(day, r.period, kpi).get((mode, r.origin_naptanid, r.dest_naptanid))
            item.update({"disparityRank": _i(d.disparity_rank) if d is not None else None,
                         "alpha": round(float(d.alpha_out), 6) if d is not None and _v(d.alpha_out) is not None else None,
                         "disparitySignificance": round(float(d.disparity_significance), 6) if d is not None and _v(d.disparity_significance) is not None else None,
                         "disparityStatus": _v(d.disparity_status) if d is not None else gold.LR_NOT_ELIGIBLE,
                         "disparityReason": _v(d.disparity_not_testable_reason) if d is not None else gold.LR_REASON_NON_POSITIVE})
        elif md == "retired":
            item["disparityRank"], item["alpha"] = None, None
        out.append(item)
    return out


def communities(v: Views, mode, kpi, method, day="all", period="all"):
    ckpi = kpi if kpi in ("distance", "service") else "traffic"
    sc = v.sc
    r = sc[(sc.day == day) & (sc.period == period) & (sc["mode"] == mode) & (sc.kpi == ckpi) & (sc.method == method)]
    return [{"naptanid": x.naptanid, "name": x.name, "lat": float(_v(x.lat) or 0), "lng": float(_v(x.lon) or 0),
             "community_id": int(_v(x.community_id) or 0), "community_color": _v(x.community_color) or "#888888",
             "community_size": int(_v(x.community_size) or 0), "modularity": round(float(_v(x.modularity) or 0), 6)}
            for x in r.sort_values(["community_id", "naptanid"]).itertuples() if x.naptanid]


def community_nmi(v: Views, day, mode, kpi="traffic", method="louvain"):
    ckpi = "distance" if kpi == "distance" else "traffic"
    sc = v.sc
    df = sc[(sc.day == day) & (sc.period != "all") & (sc["mode"] == mode) & (sc.kpi == ckpi) & (sc.method == method)]
    if df.empty:
        return []
    periods = [p for p in _PERIOD_ORDER if p in df["period"].unique()]
    if len(periods) < 2:
        return []
    pivot = df.pivot_table(index="naptanid", columns="period", values="community_id", aggfunc="first")
    pivot = pivot.reindex(columns=periods)
    n = len(periods)
    matrix = [[1.0 if i == j else 0.0 for j in range(n)] for i in range(n)]
    for i, p1 in enumerate(periods):
        for j, p2 in enumerate(periods):
            if i >= j:
                continue
            both = pivot[[p1, p2]].dropna()
            if len(both) < 2:
                continue
            nmi = normalized_mutual_info_score(both[p1].astype(int), both[p2].astype(int),
                                               average_method="arithmetic")
            matrix[i][j] = matrix[j][i] = round(float(nmi), 4)
    return matrix


def community_nmi_vs_infra(v: Views, days: list[str], legacy: bool = False):
    """One periods × days matrix per mode (Louvain traffic partition vs the distance partition).
    Legacy fixed the days to mtt/fri/sat/sun; here they are the dataset's native days.
    Louvain only, for every dataset. The bt-bck query had no method filter, so the frozen 2019 matrix mixed
    Louvain and Spectral rows in one NMI (a station appeared once per method pair) and read about 0.15 lower
    than any other year (Tube 0.61, Overground 0.60, DLR 0.57 against 0.76, 0.79, 0.73 with Louvain only).
    Corrected 2026-11-09: the parameter `legacy` is kept for the callers but no longer changes the result."""
    sc = v.sc
    df = sc[((sc.kpi == "traffic") & (sc.period != "all"))
            | ((sc.kpi == "distance") & (sc.period == "all") & (sc.day == "all"))]
    # legacy parity reproduces the baseline query, which had no method filter (Louvain and Spectral rows mixed in one NMI)
    df = df[df["mode"].isin(MODES)] if v.legacy_parity else df[df["mode"].isin(MODES) & (df.method == "louvain")]
    if df.empty:
        return {}
    result = {}
    for mode in MODES:
        infra = df[(df["mode"] == mode) & (df.kpi == "distance")][["naptanid", "community_id"]].rename(
            columns={"community_id": "infra_id"})
        if infra.empty:
            result[mode] = [[0.0] * len(days) for _ in PERIODS]
            continue
        traffic = df[(df["mode"] == mode) & (df.kpi == "traffic")]
        matrix = []
        for period in PERIODS:
            row = []
            for day in days:
                s = traffic[(traffic.day == day) & (traffic.period == period)]
                if s.empty:
                    row.append(0.0)
                    continue
                merged = s[["naptanid", "community_id"]].merge(infra, on="naptanid")
                if len(merged) < 2:
                    row.append(0.0)
                    continue
                row.append(round(float(normalized_mutual_info_score(
                    merged.community_id.astype(int), merged.infra_id.astype(int), average_method="arithmetic")), 4))
            matrix.append(row)
        result[mode] = matrix
    return result


def community_moves(v: Views, days: list[str]):
    """Which stations sit in a different zone in a traffic partition than in a reference partition:
    {mode: {stations, names, lat, lng, infra, cells[, service]}}. `stations` is the infrastructure partition's station
    list (the union with the traffic and Service partitions when the dataset has the Service perspective) and every
    other array is indexed like it: `infra` = the station's infrastructure zone id (CAPEX reference; null = none),
    `cells["<day>|<period>"]` = its traffic zone id in that day type and period (null = absent from that partition),
    `service["<day>|<period>"]` = its Service zone id in the same slot (OPEX reference; only when the dataset has the
    Service perspective, 2019). Ids are aligned (community_align), so the same id is the same zone and a station "moved"
    exactly when the two ids differ. Louvain only and the same cells as `community_nmi_vs_infra`, so the page can list the
    stations behind each heatmap cell."""
    sc = v.sc
    df = sc[sc["mode"].isin(MODES) & (sc.method == "louvain")]
    out = {}

    def rows_of(part, idx, days_):
        cells = {}
        for day in days_:
            for period in PERIODS:
                c = part[(part.day == day) & (part.period == period)].drop_duplicates("naptanid")
                if c.empty:
                    continue
                row = [None] * len(idx)
                for nid, cid in zip(c.naptanid, c.community_id):
                    i = idx.get(nid)
                    if i is not None:
                        row[i] = int(cid)
                cells[f"{day}|{period}"] = row
        return cells

    for mode in MODES:
        infra = df[(df["mode"] == mode) & (df.kpi == "distance") & (df.period == "all") & (df.day == "all")]
        infra = infra.drop_duplicates("naptanid").sort_values("naptanid")
        if infra.empty:
            continue
        traffic = df[(df["mode"] == mode) & (df.kpi == "traffic") & (df.period != "all")]
        service = df[(df["mode"] == mode) & (df.kpi == "service") & (df.period != "all")]
        pool = infra
        if v.has_service:
            # 2019: the infrastructure partition lacks the stations without distances (Northern line), the traffic and
            # Service partitions have them, so the list is the union and `infra` is null where there is no zone.
            pool = pd.concat([infra, traffic, service]).drop_duplicates("naptanid").sort_values("naptanid")
        idx = {n: i for i, n in enumerate(pool.naptanid)}
        ref = dict(zip(infra.naptanid, infra.community_id))
        out[mode] = {"stations": [str(n) for n in pool.naptanid], "names": [str(n) for n in pool.name],
                     "lat": [round(float(_v(x) or 0), 5) for x in pool.lat],
                     "lng": [round(float(_v(x) or 0), 5) for x in pool.lon],
                     "infra": [int(ref[n]) if n in ref else None for n in pool.naptanid],
                     "cells": rows_of(traffic, idx, days)}
        if v.has_service:
            out[mode]["service"] = rows_of(service, idx, days)
    return out


def community_nmi_service_vs_traffic(v: Views, days: list[str]):
    """OPEX heatmap: one periods x days matrix per mode, NMI between the Service partition (Louvain on trains per
    connection, summed over lines) and the traffic partition (Louvain on passengers) of the SAME day type and period,
    on the stations present in both. Same shape and same Louvain-only rule as `community_nmi_vs_infra` (CAPEX), 2019 only."""
    sc = v.sc
    if not v.has_service:
        return {}
    df = sc[sc["mode"].isin(MODES) & (sc.method == "louvain") & (sc.period != "all") & sc.kpi.isin(["traffic", "service"])]
    result = {}
    for mode in MODES:
        svc = df[(df["mode"] == mode) & (df.kpi == "service")]
        trf = df[(df["mode"] == mode) & (df.kpi == "traffic")]
        matrix = []
        for period in PERIODS:
            row = []
            for day in days:
                a = svc[(svc.day == day) & (svc.period == period)][["naptanid", "community_id"]]
                b_ = trf[(trf.day == day) & (trf.period == period)][["naptanid", "community_id"]]
                merged = a.merge(b_, on="naptanid", suffixes=("_service", "_traffic"))
                if len(merged) < 2:
                    row.append(0.0)
                    continue
                row.append(round(float(normalized_mutual_info_score(
                    merged.community_id_service.astype(int), merged.community_id_traffic.astype(int),
                    average_method="arithmetic")), 4))
            matrix.append(row)
        result[mode] = matrix
    return result


# ── Community similarity: NMI between the Structure, Demand and Service partitions ──────────────────────────────────

# Weight treatments. ADR-002 retired the alpha < 0.20 / 0.05 Disparity-filtered Louvain treatments: only the primary Absolute analysis
# (original weights, every connection) exists, and nothing replaces the retired ones with another threshold. Keys = file / page ids.
SIM_TREATMENTS = {"absolute": None}
SIM_SEEDS = (1, 2, 3, 4, 5)       # repeated Louvain runs (besides the reference seed 42) for the stability figure
SIM_LAYERS = [("structure", "Spatial Structure"), ("demand", "Passenger Demand"), ("service", "Service Provision")]
SIM_PAIRS = [("structure", "demand"), ("structure", "service"), ("demand", "service")]


def _sim_partition(rows: pd.DataFrame, alpha: float | None):
    """Louvain partition of one layer. rows: origin_station_id, dest_station_id, value = the ORIGINAL weight of every directed
    connection (1/km, passengers or trains, summed over lines). alpha None = Absolute = every connection; a number = Disparity
    sensitivity = the connections the Disparity filter keeps (alpha < that level) with their ORIGINAL weights: the alpha is only a
    selector and never a weight. Returns None when no graph can be built, else {labels, stations, isolated, modularity, stability}. `stations` is the number
    of stations the layer has before filtering, `isolated` those left without a connection by the filter (never dropped silently)."""
    import networkx.algorithms.community as nxc
    base = rows.groupby(["origin_station_id", "dest_station_id"], as_index=False)["value"].sum()
    base = base[base["value"] > 0]
    if base.empty:
        return None
    universe = set(base.origin_station_id) | set(base.dest_station_id)
    if alpha is not None:
        raise ValueError("Disparity-filtered treatments are retired (ADR-002): only the Absolute treatment (alpha=None) exists")
    kept = base
    G = gold._build_graph(kept)
    if G is None or G.number_of_nodes() < 2:
        return None
    parts = gold._louvain(G)
    labels = {s: i for i, nodes in enumerate(parts) for s in nodes}
    keys = sorted(labels)
    ref = [labels[k] for k in keys]
    runs = []
    for seed in SIM_SEEDS:
        other = nxc.louvain_communities(G, weight="weight", seed=seed)
        lab = {s: i for i, nodes in enumerate(other) for s in nodes}
        runs.append(normalized_mutual_info_score(ref, [lab[k] for k in keys], average_method="arithmetic"))
    return {"labels": labels, "stations": len(universe), "isolated": len(universe - set(labels)),
            "modularity": round(float(nxc.quality.modularity(G, parts, weight="weight")), 4),
            "stability": round(float(np.mean(runs)), 4)}


def _sim_cell(parts: dict) -> dict:
    """One 3 x 3 NMI cell from the layers' partitions ({layer: _sim_partition result | None}). The comparison runs on the stations
    present in the three partitions (the common universe); every layer reports how many of its stations are outside it, and how many
    the filter isolated. A layer with fewer than two communities on the common stations gives no NMI (it would be misleading)."""
    ok = [k for k, _ in SIM_LAYERS if parts.get(k)]
    common = set.intersection(*[set(parts[k]["labels"]) for k in ok]) if ok else set()
    layers = {}
    for k, _ in SIM_LAYERS:
        r = parts.get(k)
        if not r:
            layers[k] = None
            continue
        sub = {s: r["labels"][s] for s in common}
        layers[k] = {"communities": len(set(r["labels"].values())), "communities_common": len(set(sub.values())),
                     "stations": r["stations"], "in_partition": len(r["labels"]), "isolated": r["isolated"],
                     "excluded": len(r["labels"]) - len(common), "modularity": r["modularity"], "stability": r["stability"]}
    nmi = {f"{a}_{b}": None for a, b in SIM_PAIRS}
    if len(ok) == 3 and len(common) >= 2:
        keys = sorted(common)
        for a, b in SIM_PAIRS:
            la, lb = [parts[a]["labels"][s] for s in keys], [parts[b]["labels"][s] for s in keys]
            if len(set(la)) >= 2 and len(set(lb)) >= 2:
                nmi[f"{a}_{b}"] = round(float(normalized_mutual_info_score(la, lb, average_method="arithmetic")), 4)
    status = "ok" if all(x is not None for x in nmi.values()) else "insufficient"
    return {"status": status, "n_common": len(common), "layers": layers, "nmi": nmi}


def _sim_leakage(f_rows: pd.DataFrame, parts: dict):
    """Passenger Movement Across Community Boundaries for ONE cell of the similarity export: the share of the passenger flow of the
    scope (f_rows = RAW passengers per directed pair, A->B and B->A kept apart) on connections whose two stations sit in different
    communities, once per layer, using the SAME Absolute partitions as the NMI of the cell. The passenger flow is the weight of all
    three calculations (Structure and Service only supply the communities). A station without a community leaves that layer's figures
    and is counted: coverage_pct = included flow / full flow of the scope. leakage None = no included flow (not zero). Differences
    from the Demand reference are percentage points. Never used as a quality score."""
    if f_rows is None or not len(f_rows):
        return None
    o = f_rows.origin_station_id.to_numpy()
    d = f_rows.dest_station_id.to_numpy()
    w = f_rows.value.to_numpy(float)
    full = float(w.sum())
    out: dict = {}
    for k, _ in SIM_LAYERS:
        r = parts.get(k)
        if not r:
            out[k] = None
            continue
        rec = _leakage_record(o, d, w, r["labels"])
        rec["full_passenger_flow"] = round(full, 3)
        rec["coverage_pct"] = None if full <= 0 else round(100.0 * rec["total_passenger_flow"] / full, 4)
        out[k] = rec

    def pct(k):
        return None if not out.get(k) else out[k]["boundary_leakage_pct"]

    for k in ("structure", "service"):
        a, b = pct(k), pct("demand")
        out[f"{k}_vs_demand_gap_pp"] = None if a is None or b is None else round(a - b, 4)
    return out


def community_similarity(v: Views, days: list[str]):
    """Interactive Community Similarity: for each mode, weight treatment (SIM_TREATMENTS) and temporal scope, the symmetric
    3 x 3 NMI matrix between the Louvain partitions (seed 42, resolution 1) of the Spatial Structure (1/km), Passenger Demand
    (passengers) and Service Provision (trains) layers, plus what the page shows beside it (community counts, isolated and
    excluded stations, stability over SIM_SEEDS). Scopes: `year` = every day type and period summed (the aggregate partitions of
    the Demand and Service sections), `day[d]` = all periods of one day type, `band[d][period]`. Structure is static: the same
    partition in every scope of a mode and treatment. {"meta": {...}, "cells": {mode: {treatment: {year, day, band}}}}.
    The Absolute cells also carry `leakage` (see _sim_leakage). No Combined mode: the three layers are built per mode."""
    if v.flow is None or v.trains is None or v.edges is None:
        return {}
    cols = ["origin_station_id", "dest_station_id", "value"]
    cells: dict = {}
    for mode in MODES:
        e = v.edges[(v.edges["mode"] == mode) & (v.edges.distance_km > 0)]
        struct_rows = e.assign(value=(1.0 / e.distance_km).round(6))[cols]
        flow = v.flow[v.flow["mode"] == mode].rename(columns={"passengers": "value"})
        trn = v.trains[v.trains["mode"] == mode].rename(columns={"trains": "value"})
        out = {}
        for treatment, dis in SIM_TREATMENTS.items():
            struct = _sim_partition(struct_rows, dis)

            def cell(f_rows, t_rows, dis=dis, struct=struct):
                parts = {"structure": struct,
                         "demand": _sim_partition(f_rows, dis) if len(f_rows) else None,
                         "service": _sim_partition(t_rows, dis) if len(t_rows) else None}
                c = _sim_cell(parts)
                if dis is None:      # the leakage view uses the Absolute partitions only, never a Disparity p-value
                    c["leakage"] = _sim_leakage(f_rows, parts)
                return c

            res = {"year": cell(flow[cols], trn[cols]), "day": {}, "band": {}}
            for d in days:
                fd, td = flow[flow.day == d], trn[trn.day == d]
                if fd.empty and td.empty:
                    continue
                res["day"][d] = cell(fd[cols], td[cols])
                res["band"][d] = {}
                for period in PERIODS:
                    fp, tp = fd[fd.period == period], td[td.period == period]
                    if fp.empty and tp.empty:
                        continue
                    res["band"][d][period] = cell(fp[cols], tp[cols])
            out[treatment] = res
        cells[mode] = out
    return {"meta": {"treatments": [{"id": k, "alpha": a} for k, a in SIM_TREATMENTS.items()], "resolution": 1.0, "seed": 42, "stability_seeds": list(SIM_SEEDS),
                     "layers": [{"id": k, "label": n} for k, n in SIM_LAYERS], "pairs": [f"{a}_{b}" for a, b in SIM_PAIRS],
                     "periods": PERIODS, "days": days},
            "cells": cells}


def raw_flow(v: Views, day: str):
    """ORIGINAL (un-normalised, un-filtered) weight of every directed connection of one day type, per period and mode: the
    passengers (Demand layer) and, where the Service perspective exists, the trains (Service layer). The weight-retention of the
    backbone comparison sums these, never a significance. {period: {mode: [[source, target, passengers, trains|null], ...]}},
    only connections with a non-zero value in at least one layer."""
    if v.flow is None:
        return {}
    pax = v.flow[v.flow.day == day][["mode", "period", "origin_station_id", "dest_station_id", "passengers"]]
    key = ["mode", "period", "origin_station_id", "dest_station_id"]
    if v.trains is not None:
        trn = v.trains[v.trains.day == day][key + ["trains"]]
        both = pax.merge(trn, on=key, how="outer")
    else:
        both = pax.assign(trains=np.nan)
    out: dict = {}
    for r in both.itertuples():
        t = None if pd.isna(r.trains) else round(float(r.trains), 3)
        p = 0.0 if pd.isna(r.passengers) else round(float(r.passengers), 3)
        out.setdefault(r.period, {}).setdefault(r.mode, []).append([r.origin_station_id, r.dest_station_id, p, t])
    return out


def _leakage_record(o, d, w, comm: dict) -> dict:
    """Boundary leakage of ONE partition on a directed passenger-flow table. o, d = origin / destination station ids,
    w = passengers per directed row, comm = station id -> community id. Rows with an unassigned endpoint are excluded and
    reported (never silently assigned); directions are never merged."""
    co = np.array([comm.get(x, -1) for x in o])
    cd = np.array([comm.get(x, -1) for x in d])
    ok = (co >= 0) & (cd >= 0)
    inc = w[ok]
    cross = (co != cd)[ok]
    total = float(inc.sum())
    boundary = float(inc[cross].sum())
    internal = float(inc[~cross].sum())
    if not math.isclose(internal + boundary, total, rel_tol=1e-9, abs_tol=1e-6):
        raise AssertionError(f"internal + boundary != total: {internal} + {boundary} vs {total}")
    leak = boundary / total if total > 0 else None          # no flow: unknown, not zero
    return {"community_count": len(set(comm.values())),
            "total_passenger_flow": round(total, 3), "internal_passenger_flow": round(internal, 3),
            "boundary_passenger_flow": round(boundary, 3),
            "boundary_leakage": None if leak is None else round(leak, 6),
            "boundary_leakage_pct": None if leak is None else round(100 * leak, 4),
            "internal_edge_count": int((~cross).sum()), "boundary_edge_count": int(cross.sum()),
            "excluded_edge_count": int((~ok).sum()), "excluded_passenger_flow": round(float(w[~ok].sum()), 3)}


def boundary_leakage(v: Views, year: int, days: list[str]):
    """Demand-weighted boundary leakage: the share of passenger flow carried by directed connections whose two stations
    sit in different communities, for the Structure (1/D Louvain), Demand (passenger-weighted Louvain) and Service
    (train-frequency-weighted Louvain, datasets with the Service perspective) partitions of the same mode, year, day and
    period. The flow population is the SAME for the three partitions (raw passengers per directed pair, all lines summed:
    the weights the traffic communities are built from); only the community assignment changes. Edges with an endpoint
    outside a partition are excluded from that partition's figures and counted (excluded_*), so a partition that covers
    fewer stations shows it. One record per mode, day, period and partition type."""
    if v.flow is None:
        return []
    sc = v.sc[v.sc.method == "louvain"]
    types = [("Structure", "distance"), ("Demand", "traffic")] + ([("Service", "service")] if v.has_service else [])
    rows = []
    for mode in MODES:
        fm = v.flow[v.flow["mode"] == mode]
        base = sc[sc["mode"] == mode]
        struct = base[(base.kpi == "distance") & (base.day == "all") & (base.period == "all")]
        struct = dict(zip(struct.naptanid, struct.community_id.astype(int)))
        for day in days:
            for period in PERIODS:
                f = fm[(fm.day == day) & (fm.period == period)]
                if f.empty:
                    continue
                o, d, w = f.origin_station_id.to_numpy(), f.dest_station_id.to_numpy(), f.passengers.to_numpy(float)
                for ptype, kpi in types:
                    if kpi == "distance":
                        comm = struct
                    else:
                        part = base[(base.kpi == kpi) & (base.day == day) & (base.period == period)]
                        comm = dict(zip(part.naptanid, part.community_id.astype(int)))
                    if not comm:
                        continue
                    rows.append({"mode": mode, "year": int(year), "day": day, "period": period,
                                 "partition_type": ptype, **_leakage_record(o, d, w, comm)})
    return rows


def community_dendrogram(v: Views, mode, kpi, day="all", period="all"):
    cd = v.cd
    r = cd[(cd.day == day) & (cd.period == period) & (cd["mode"] == mode) & (cd.kpi == kpi)].sort_values("level")
    return [{"level": int(x.level), "comm_a": int(x.comm_a), "comm_b": int(x.comm_b),
             "merge_weight": float(x.merge_weight), "parent_id": int(x.parent_id)} for x in r.itertuples()]


# ── Request plan and paths ──────────────────────────────────────────────────

def requests(days: list[str], has_operations: bool, has_assortativity: bool = False, has_service: bool = False,
             has_flow: bool = False, retired_disparity: frozenset = frozenset()):
    """(endpoint, params) for every file of one dataset, in API parameter form (day = native code). `retired_disparity` =
    Views.disp_retired: KPIs with no Disparity in current generation (ADR-002): their Disparity files are not planned."""
    kpis = ["traffic", "traffic_distances"] + (["efficiencies", "distress"] if has_operations else [])
    yield "stations", {}
    yield "community-nmi-vs-infra", {}
    yield "community-moves", {}
    yield "traffic-distribution", {}
    if has_operations:
        yield "robustness-efficiency", {}
    if has_assortativity:
        yield "assortativity", {}
    if has_flow:        # raw passenger flows available: boundary leakage of the community partitions
        yield "boundary-leakage", {}
        yield "period-distribution", {}     # 6D-1: average hourly Demand (and Service when trains exist) per native day and period
        if has_service:  # ... and raw trains: the Structure / Demand / Service community similarity (NMI)
            yield "community-similarity", {}
            yield "operations-synthesis", {}    # I6H: Demand-Service alignment, community alignment and strict leakage per day and period (additive)
    if has_service:     # Service perspective (2019): Disparity only, one method per Operations perspective
        yield "community-nmi-service-vs-traffic", {}
        yield "service-distribution", {}
        for mode in MODES:
            yield "communities", {"mode": mode, "kpi": "service", "method": "louvain"}
    for mode in MODES:
        for kpi in ("traffic", "distance"):
            for method in COMMUNITY_METHODS:
                yield "communities", {"mode": mode, "kpi": kpi, "method": method}
            yield "community-dendrogram", {"mode": mode, "kpi": kpi}
    for method in BACKBONE_METHODS:
        if method == "disparity" and "distance" in retired_disparity:
            continue
        yield "backbone", {"kpi": "distance", "method": method}
    for day in days:
        yield "timeseries", {"day": day}
        yield "station-activity-day", {"day": day}
        for period in PERIODS:
            yield "station-activity", {"day": day, "period": period}
            for kpi in kpis:
                for method in BACKBONE_METHODS:
                    if method == "disparity" and kpi in retired_disparity:
                        continue
                    yield "backbone", {"day": day, "period": period, "kpi": kpi, "method": method}
        for kpi in ["traffic"] + (["efficiencies", "distress"] if has_operations else []):
            for method in BACKBONE_METHODS:
                if method == "disparity" and kpi in retired_disparity:
                    continue
                yield "backbone-day", {"day": day, "kpi": kpi, "method": method}
        if has_flow:     # original weights (passengers, trains) behind the backbone comparison
            yield "raw-flow", {"day": day}
        if has_service:
            for method in ("disparity", "sorted"):      # the Service map: Raw (sorted) and Disparity, in 15-min slots
                yield "backbone-day", {"day": day, "kpi": "service", "method": method}
            for period in PERIODS:
                for method in BACKBONE_METHODS:     # all three: the backbone comparison sets Service Disparity against GloSS and Sorted
                    yield "backbone", {"day": day, "period": period, "kpi": "service", "method": method}
            for mode in MODES:
                yield "edge-ranking", {"day": day, "mode": mode, "kpi": "service"}
                for gran in ("period", "qhr"):          # Service rank correlation: Raw ("weight") and Disparity rankings
                    for method in ("weight", "disparity"):
                        yield "period-correlation", {"day": day, "mode": mode, "granularity": gran,
                                                     "method": method, "kpi": "service"}
        for mode in MODES:
            yield "qhr-timeseries", {"day": day, "mode": mode}
            for method in COMMUNITY_METHODS:
                yield "community-nmi", {"day": day, "mode": mode, "method": method}
            for kpi in kpis + ["distance"]:
                yield "edge-ranking", {"day": day, "mode": mode, "kpi": kpi}
            for gran in ("period", "qhr"):
                for method in CORR_METHODS:
                    for kpi in kpis:
                        if method == "disparity" and kpi in retired_disparity:
                            continue
                        yield "period-correlation", {"day": day, "mode": mode, "granularity": gran,
                                                     "method": method, "kpi": kpi}
                if has_operations:
                    for method_b in ("disparity", "gloss"):
                        yield "period-cross-correlation", {
                            "day": day, "mode": mode, "granularity": gran, "method_a": "sorted",
                            "kpi_a": "distress", "method_b": method_b, "kpi_b": "efficiencies"}


def path(endpoint: str, p: dict) -> str:
    """Relative path of one file inside the dataset folder."""
    if endpoint in ("stations", "community-nmi-vs-infra", "community-nmi-service-vs-traffic", "community-moves",
                    "boundary-leakage", "community-similarity", "traffic-distribution", "service-distribution",
                    "robustness-efficiency", "assortativity", "period-distribution", "operations-synthesis"):
        return f"{endpoint}.json"
    if endpoint == "communities":
        return f"communities/{p['mode']}-{p['kpi']}-{p['method']}.json"
    if endpoint == "community-dendrogram":
        return f"community-dendrogram/{p['mode']}-{p['kpi']}.json"
    if endpoint == "backbone" and p["kpi"] == "distance":
        return f"backbone/distance-{p['method']}.json"
    d = p["day"]
    if endpoint in ("timeseries", "station-activity-day", "raw-flow"):
        return f"{d}/{endpoint}.json"
    if endpoint == "station-activity":
        return f"{d}/station-activity/{slug(p['period'])}.json"
    if endpoint == "backbone":
        return f"{d}/backbone/{slug(p['period'])}-{p['kpi']}-{p['method']}.json"
    if endpoint == "backbone-day":
        return f"{d}/backbone-day/{p['kpi']}-{p['method']}.json"
    m = p["mode"]
    if endpoint == "qhr-timeseries":
        return f"{d}/{m}/qhr-timeseries.json"
    if endpoint == "community-nmi":
        return f"{d}/{m}/community-nmi-{p['method']}.json"
    if endpoint == "edge-ranking":
        return f"{d}/{m}/edge-ranking/{p['kpi']}.json"
    if endpoint == "period-correlation":
        return f"{d}/{m}/period-correlation/{p['granularity']}-{p['method']}-{p['kpi']}.json"
    if endpoint == "period-cross-correlation":
        return (f"{d}/{m}/period-cross-correlation/{p['granularity']}-{p['method_a']}-{p['kpi_a']}-"
                f"{p['method_b']}-{p['kpi_b']}.json")
    raise ValueError(endpoint)


def compute(v: Views, endpoint: str, p: dict, year: int, days: list[str], frozen: bool = False):
    """Dispatch one request to its endpoint function. frozen = legacy dataset (nbt19)."""
    if endpoint == "stations":
        return stations(v, frozen)
    if endpoint == "community-nmi-vs-infra":
        return community_nmi_vs_infra(v, days, legacy=frozen)
    if endpoint == "community-moves":
        return community_moves(v, days)
    if endpoint == "community-nmi-service-vs-traffic":
        return community_nmi_service_vs_traffic(v, days)
    if endpoint == "boundary-leakage":
        return boundary_leakage(v, year, days)
    if endpoint == "community-similarity":
        return community_similarity(v, days)
    if endpoint == "traffic-distribution":
        return traffic_distribution(v, days)
    if endpoint == "service-distribution":
        return service_distribution(v, days)
    if endpoint == "period-distribution":
        return period_distribution(v, days, year)
    if endpoint == "operations-synthesis":
        return operations_synthesis(v, days, year)
    if endpoint == "robustness-efficiency":
        return robustness_efficiency(v, days)
    if endpoint == "assortativity":
        return assortativity(v)
    if endpoint == "communities":
        return communities(v, p["mode"], p["kpi"], p["method"])
    if endpoint == "community-dendrogram":
        return community_dendrogram(v, p["mode"], p["kpi"])
    if endpoint == "backbone":
        return backbone(v, p.get("day"), p.get("period"), p["kpi"], p["method"])
    if endpoint == "timeseries":
        return timeseries(v, p["day"])
    if endpoint == "raw-flow":
        return raw_flow(v, p["day"])
    if endpoint == "station-activity-day":
        return station_activity_day(v, p["day"])
    if endpoint == "station-activity":
        return station_activity(v, p["day"], p["period"])
    if endpoint == "backbone-day":
        return backbone_day(v, p["day"], p["kpi"], p["method"])
    if endpoint == "qhr-timeseries":
        return qhr_timeseries(v, p["day"], p["mode"])
    if endpoint == "community-nmi":
        return community_nmi(v, p["day"], p["mode"], "traffic", p["method"])
    if endpoint == "edge-ranking":
        return edge_ranking(v, p["day"], p["kpi"], p["mode"], year)
    if endpoint == "period-correlation":
        method = "sorted" if p["method"] == "weight" else p["method"]      # same rank column
        key = ("corr", p["day"], p["mode"], p["granularity"], method, p["kpi"])
        cache = v.__dict__.setdefault("_corr", {})
        if key not in cache:
            cache[key] = period_correlation(v, p["day"], p["granularity"], method, p["kpi"], p["mode"])
        return cache[key]
    if endpoint == "period-cross-correlation":
        return period_cross_correlation(v, p["day"], p["granularity"], p["method_a"], p["kpi_a"],
                                        p["method_b"], p["kpi_b"], p["mode"])
    raise ValueError(endpoint)


# ── Export orchestration: frozen-dataset protection and explicit endpoint selection ──────────────────────────────────────────
# Used by export_static.Notebook (and the tests); pure functions, no Fabric dependency. The protection lives HERE, at the export
# boundary: an ordinary export never regenerates a frozen dataset, and a frozen dataset can only receive an explicitly requested,
# explicitly authorised ADDITIVE product (FROZEN_ADDITIVE_ENDPOINTS). Nothing else in the pipeline is affected.

FROZEN_DATASETS = frozenset({"nbt19"})              # floor of the protection; Dim_Dataset.is_frozen can only add to it
FROZEN_ADDITIVE_ENDPOINTS = ("period-distribution", "operations-synthesis")    # the only products a frozen dataset may receive (additive: no legacy file is rewritten)


def endpoint_names() -> frozenset:
    """Every endpoint name of the request plan (independent of any dataset)."""
    return frozenset(e for e, _ in requests(["mtt"], True, True, True, True))


def _flag(value, name: str) -> bool:
    s = str(value).strip().lower()
    if s in ("true", "1", "yes"):
        return True
    if s in ("", "false", "0", "no"):
        return False
    raise ValueError(f"{name}={value!r}: expected true or false")


def normalize_endpoints(spec) -> list[str]:
    """Comma-separated endpoint names (`period_distribution` and `period-distribution` are the same name) -> canonical names; an
    unknown name is rejected, never ignored."""
    names = []
    for raw in str(spec or "").split(","):
        n = raw.strip().lower().replace("_", "-")
        if not n:
            continue
        if n not in endpoint_names():
            raise ValueError(f"unknown endpoint {raw.strip()!r}; known endpoints: {', '.join(sorted(endpoint_names()))}")
        if n not in names:
            names.append(n)
    return names


def plan_export(datasets, endpoints="", allow_frozen=False, supported=(), frozen=(), mode: str = "export"):
    """Resolve the notebook parameters into [(dataset_id, endpoints | None)].

    datasets    comma-separated ids; empty = every supported dataset that is NOT frozen
    endpoints   empty = the dataset's complete export; else only those endpoints (no meta.json is rewritten for such a run)
    allow_frozen  explicit authorisation to touch a frozen dataset
    mode        "snapshot" reads the inputs into Files/export_src and writes no export file: it is not restricted
    Rejected (ValueError, nothing is run): unknown dataset, unknown endpoint, a frozen dataset without authorisation, a frozen
    dataset without an explicit endpoint list, a frozen dataset with an endpoint outside FROZEN_ADDITIVE_ENDPOINTS."""
    allow = _flag(allow_frozen, "allow_frozen")
    frozen_ids = set(frozen) | set(FROZEN_DATASETS)
    supported = list(supported)
    eps = normalize_endpoints(endpoints)
    ids = [d.strip() for d in str(datasets or "").split(",") if d.strip()]
    if not ids:
        ids = [d for d in supported if d not in frozen_ids]
    for ds in ids:
        if ds not in supported:
            raise ValueError(f"unknown dataset {ds!r}; supported: {', '.join(supported)}")
    plan = []
    for ds in ids:
        if mode == "snapshot":
            plan.append((ds, None))
            continue
        if ds in frozen_ids:
            if not allow:
                raise ValueError(f"{ds} is a frozen legacy dataset: refused without allow_frozen=true "
                                 f"(an ordinary export never regenerates it)")
            if not eps:
                raise ValueError(f"{ds} is frozen: a complete export is not supported; request explicitly endpoints="
                                 f"{','.join(FROZEN_ADDITIVE_ENDPOINTS)}")
            bad = [e for e in eps if e not in FROZEN_ADDITIVE_ENDPOINTS]
            if bad:
                raise ValueError(f"{ds} is frozen: endpoint(s) {', '.join(bad)} would rewrite a legacy product; only "
                                 f"{', '.join(FROZEN_ADDITIVE_ENDPOINTS)} may be generated")
        plan.append((ds, eps or None))
    return plan


def generate_dataset(v: Views, ds: str, info, codes: list[str], write, endpoints=None, allow_frozen: bool = False) -> list[str]:
    """Compute and `write(rel, obj)` the files of one dataset (rel = `<dataset>/<path>`); returns the relative paths written.
    endpoints=None: the complete request plan. Else only those endpoints, and a requested endpoint the dataset does not plan
    (for example period-distribution without raw flows) is an error, never a silent skip. Writes NO meta.json: the caller does
    that for a complete export only. A frozen dataset is refused unless allow_frozen and every endpoint is additive."""
    frozen = bool(info["is_frozen"]) or ds in FROZEN_DATASETS
    sel = list(endpoints) if endpoints else None
    if frozen and (not allow_frozen or not sel or any(e not in FROZEN_ADDITIVE_ENDPOINTS for e in sel)):
        raise ValueError(f"{ds} is frozen: only an explicitly authorised additive endpoint "
                         f"({', '.join(FROZEN_ADDITIVE_ENDPOINTS)}) may be generated")
    plan = list(requests(codes, bool(info["has_operations"]), v.assort is not None, v.has_service, v.flow is not None, v.disp_retired))
    if sel is not None:
        known = {e for e, _ in plan}
        missing = [e for e in sel if e not in known]
        if missing:
            raise ValueError(f"{ds} does not plan endpoint(s) {', '.join(missing)} (inputs not available for this dataset)")
        plan = [(e, p) for e, p in plan if e in sel]
    done, seen = [], set()
    for endpoint, p in plan:
        rel = f"{ds}/{path(endpoint, p)}"
        if rel in seen:
            continue
        write(rel, compute(v, endpoint, p, int(info["year"]), codes, frozen))
        seen.add(rel)
        done.append(rel)
    return done


def disparity_meta(v: Views) -> dict | None:
    """Manifest `disparity` entry (ADR-002): the corrected product and the KPIs it covers, None for a legacy / not yet migrated
    dataset (and for the legacy traffic Disparity of a frozen dataset, which is not part of it)."""
    if v.disp is None or not v.disp_kpis:
        return None
    return {"version": gold.DISPARITY_PRODUCT_VERSION, "kpis": sorted(v.disp_kpis),
            "status": ["TESTABLE", "NOT_TESTABLE", "NOT_ELIGIBLE"], "retired_kpis": sorted(v.disp_retired)}


def meta(dataset: dict, days: list[dict], files: int, has_assortativity: bool = False,
         has_service: bool = False, has_flow: bool = False, disparity: dict | None = None) -> dict:
    """Manifest entry. dataset: dataset_id, year, label, has_operations, is_frozen.
    days: [{code, label, frame}] in day order."""
    ops = bool(dataset["has_operations"])
    return {"id": dataset["dataset_id"], "year": int(dataset["year"]), "label": dataset["label"],
            "has_operations": ops, "frozen": bool(dataset["is_frozen"]), "days": days, "modes": MODES,
            "periods": PERIODS, "qhr_slots": QHR_ACTIVE,
            "kpis": ["traffic", "traffic_distances"] + (["efficiencies", "distress"] if ops else []) + ["distance"],
            "backbone_methods": BACKBONE_METHODS, "community_methods": COMMUNITY_METHODS,
            "assortativity": bool(has_assortativity), "service": bool(has_service),
            "leakage": bool(has_flow), "overlap": bool(has_flow),
            "similarity": bool(has_flow and has_service),
            "period_distribution": bool(has_flow),          # 6D-1: period-distribution.json (average hourly Demand / Service per day type and period)
            "operations_synthesis": bool(has_flow and has_service and disparity is not None),     # I6H: operations-synthesis.json (needs the corrected Disparity)
            # ADR-002: the corrected outgoing Disparity product of this dataset (None = legacy / not yet migrated)
            "disparity": disparity, "files": files}
