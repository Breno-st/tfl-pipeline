"""Disruption-consequence static export (Increment 3, nbt19 only). Pure pandas, NO recalculation and no analytics: it re-shapes the frozen
CURRENT_POST_RECOVERY closure-v1 products (`pipeline/disruption.py`, warehouse `tfl.Fact_EdgeDisruptionConsequence`) as NEW JSON files.

Sources (all frozen, hash-verified by scripts/export_disruption.py):
  Analysis Pack  disruption/edge_consequence_2019.csv        22,368 closure-v1 rows (one per directed edge x day x period), with station ids
                 disruption/consequence_alignment_2019.csv   validated tau-b comparisons, 72 families x 24
  Agent pack     05_DISRUPTION_EDGE_EVIDENCE.csv             the same 22,368 rows with the interpretation context: passenger flow and rank, Demand
                                                             outgoing-v1 Disparity significance / rank, scheduled service, physical distance
                 05A_DISRUPTION_FAMILY_SUMMARY.csv           the 72 family summaries
                 06_REPRESENTATIVE_CASES.csv                 the rule-selected case candidates (the four approved cases are picked by their approved rule)
  Ledger         ai-system/evidence/tfl/inputs/REPRESENTATIVE_CASES_FINAL.csv   approved purpose, interpretation and caveat of the four cases

Files (under <root>/nbt19/, additive; not part of requests()/path() of export.py):
  disruption-edges.json                   edge dimension: stable edge id, stations, lines, physical distance
  disruption-consequence-<day>-<mode>.json  consequence rows of one day type and mode, all six periods (12 files)
  disruption-families.json                72 family summaries (05A)
  disruption-association.json             validated tau-b comparisons of the families (1,728 rows)
  disruption-cases.json                   the four approved cases

Every file is {"meta", "columns", "rows"} (positional rows). null = undefined / not applicable, never zero; a value of 0 is a real zero.
"""
from __future__ import annotations

import json
import math

import numpy as np
import pandas as pd

SCHEMA_VERSION = 1
DATASET = "nbt19"
MODEL_VERSION = "closure-v1"
IMPEDANCE = "fastest-line-time-v1"
PRODUCT_STATE = "CURRENT_POST_RECOVERY"
MODES = ["tube", "overground", "dlr"]
DAYS = ["FRI", "MTT", "SAT", "SUN"]
PERIODS = ["Morning", "AM Peak", "Midday", "PM Peak", "Evening", "Late"]

APPROVED = [  # (case_id of the final ledger, approved selection rule)
    ("CASE_EUSTON_WARREN", "1_high_magnitude_low_delay"), ("CASE_PRESTON_NORTHWICK", "2_lower_magnitude_very_high_delay"),
    ("CASE_SURREY_CANADA", "7_agreement"), ("CASE_CLAPHAM_STOCKWELL", "4a_high_disconnected_share")]
CASE_NOTES = {  # approved reading rules recorded in E-003 (F05, PHL rule, EXT01) and E-004
    "CASE_EUSTON_WARREN": "Low mean additional time refers to the journey time lost per rerouting passenger; it does not mean low total consequence: many passengers are exposed and the total passenger-hours lost is substantial. A rule-selected example, not a ranking of risk.",
    "CASE_PRESTON_NORTHWICK": "Lower use with a severe detour for the passengers who can reroute. A rule-selected example, not a ranking of risk; show it with the convergence case.",
    "CASE_SURREY_CANADA": "Several importance definitions (absolute magnitude, outgoing local relevance, passenger-hours lost) agree for this connection; the convergence counter-case to the divergence examples.",
    "CASE_CLAPHAM_STOCKWELL": "Disconnection and zero passenger-hours lost are distinct: PHL excludes disconnected journeys by design, so read it with the disconnected passengers and share; mean additional time is null because no journey can reroute. EXTERNAL_CONVERGENCE_OF_INTEREST with an independent London metro vulnerability study (Chopra, Dillon, Bilec and Khanna, 2016); this is not validation: direction, era, data, population and method differ.",
}
CASE_LABEL = {"CASE_CLAPHAM_STOCKWELL": "EXTERNAL_CONVERGENCE_OF_INTEREST"}

SEMANTICS = {
    "scenario": "counterfactual closure of ONE directed physical connection (every parallel line of that station pair, that direction only); not a failure probability, a prediction, a recovery simulation or a capacity study",
    "routing": "closure-v1: one graph per mode (tube, overground, dlr), directed edges, shortest paths on the scheduled time of the fastest line (fastest-line-time-v1); no walking links, no cross-mode substitution, no transfer-aware multilayer routing",
    "affected": "an OD journey is affected when the closed edge lies on a shortest path of the journey AND the best alternative is strictly longer (reroutable) or does not exist (disconnected); a journey with an equally fast alternative is not affected",
    "disconnected": "journeys with no path without the edge are classified DISCONNECTED; they get no delay (not infinite, not capped, not walking, not zero) and are excluded from passenger_hours_lost and mean_additional_minutes",
    "passenger_hours_lost": "sum(q x additional time) / 60 over the REROUTABLE affected journeys only; 0 does not mean no disruption: always read it with disconnected_passengers and disconnected_demand_share",
    "mean_additional_minutes": "mean additional journey time of the REROUTABLE affected journeys (null when none can reroute)",
    "mean_delay_through_min": "mean additional time over every journey whose shortest path uses the edge and that still has a path (equal-time alternatives count with 0): the population of the historical EDIT measure",
    "denominators": "represented_od_demand = OD demand of the family that is routable in the modelled network (origin != destination, reachable); affected_share and disconnected_demand_share divide by it; disconnected_share_among_affected divides by affected_passengers",
    "population": "OD journeys are the passengers of tfl.Fact_OD_Demand (period band totals, 2019 only); passenger_flow is the model-assigned NUMBAT link load of the edge (not OD journeys) and is null for edges without Demand weight (508 rows): never imputed",
    "nbt19_only": "an authoritative OD matrix and scheduled segment times exist for 2019 only; 2020-2025 are INPUT_MISSING and no 2019 OD is applied to later networks",
    "claim_boundary": "scenario indicator of model consequences: no failure probability, no resilience or risk score, no investment or capacity statement; the cases are rule-selected examples, not universal exemplars",
}
UNITS = {"passengers": "OD journey passengers of the period band (not per hour)", "passenger_flow": "model-assigned passengers on the edge, period band", "minutes": "additional scheduled journey minutes",
         "passenger_hours_lost": "passenger-hours of the period band", "shares": "[0, 1]", "distance_km": "WGS-84 geodesic distance between the two stations",
         "service_frequency": "scheduled trains of the period band, all lines of the directed pair summed", "service_trains_per_hour": "service_frequency / band hours"}


def _v(x):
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


def edge_id(mode: str, origin: str, dest: str) -> str:
    return f"{mode}:{origin}>{dest}"


def _meta(kind: str, grain: str, source: dict, extra: dict | None = None) -> dict:
    m = {"schema": f"tfl.disruption.{kind}/{SCHEMA_VERSION}", "schema_version": SCHEMA_VERSION, "product": "disruption-consequence", "product_version": MODEL_VERSION,
         "impedance_version": IMPEDANCE, "product_state": PRODUCT_STATE, "dataset": DATASET, "year": 2019, "scope": "nbt19 only, within-mode closure-v1",
         "modes": MODES, "days": DAYS, "periods": PERIODS, "grain": grain, "semantics": SEMANTICS, "units": UNITS,
         "null_semantics": "null = the statistic is undefined or does not apply (no Demand weight, nothing reroutable, no affected journey, no testable Disparity edge); it is never zero and never imputed; 0 is a real zero",
         "source": source}
    if extra:
        m.update(extra)
    return m


def _source(files: list[str], hashes: dict) -> dict:
    return {"files": files, "sha256": {f: hashes[f] for f in files}, "transformation": "joined 1:1 and re-shaped only (no recalculation, no rounding, no filtering other than the declared scope)"}


# ── joined edge table ─────────────────────────────────────────────────────────

CONS_COLS = [("passenger_flow", "e5"), ("demand_rank", "e5"), ("demand_disparity_status", "e5"), ("demand_disparity_significance", "e5"), ("demand_disparity_rank", "e5"),
             ("service_frequency", "e5"), ("service_trains_per_hour", "e5"), ("service_rank", "e5"),
             ("represented_od_demand", "ec"), ("outside_network_od_demand", "ec"), ("unreachable_od_demand", "ec"), ("self_od_demand", "ec"), ("through_od_volume", "ec"),
             ("affected_passengers", "e5"), ("affected_share", "e5"), ("reroutable_passengers", "e5"), ("mean_additional_minutes", "e5"), ("mean_delay_through_min", "ec"),
             ("max_delay_min", "ec"), ("passenger_hours_lost", "e5"), ("disconnected_passengers", "e5"), ("disconnected_demand_share", "e5"), ("disconnected_share_among_affected", "e5"),
             ("detour_ratio", "e5"), ("n_affected_od", "ec"), ("n_disconnected_od", "ec"), ("ranking_tier", "e5"), ("consequence_rank_in_family", "e5"),
             ("population_status", "e5"), ("edge_time_source", "ec")]
INT_COLS = {"demand_rank", "demand_disparity_rank", "service_frequency", "service_rank", "n_affected_od", "n_disconnected_od", "ranking_tier", "consequence_rank_in_family", "slot"}


def join_edges(e5: pd.DataFrame, ec: pd.DataFrame) -> pd.DataFrame:
    """The authoritative edge table (22,368 rows): agent-pack interpretation fields joined 1:1 to the Analysis Pack closure-v1 rows (key: mode, day, slot, station names;
    the Analysis Pack carries the station ids). Joins are asserted 1:1 and the shared fields asserted equal."""
    assert set(e5.product_state) == {PRODUCT_STATE} and set(ec.product_state) == {PRODUCT_STATE}
    assert set(ec.scenario_version) == {MODEL_VERSION} and set(ec.impedance_version) == {IMPEDANCE} and set(ec.dataset) == {DATASET}
    assert not e5.duplicated(["mode", "day", "slot", "origin", "destination"]).any() and not ec.duplicated(["mode", "day", "slot", "origin_station_id", "dest_station_id"]).any()
    m = ec.merge(e5, left_on=["mode", "day", "slot", "origin_name", "dest_name"], right_on=["mode", "day", "slot", "origin", "destination"], how="outer",
                 suffixes=("_ec", "_e5"), indicator=True, validate="one_to_one")
    assert (m["_merge"] == "both").all(), "edge tables do not join 1:1"
    pairs = [("affected_volume", "affected_passengers"), ("passenger_hours_lost_ec", "passenger_hours_lost_e5"), ("disconnected_volume", "disconnected_passengers"),
             ("edge_passengers", "passenger_flow"), ("mean_delay_min", "mean_additional_minutes"), ("reroutable_volume", "reroutable_passengers"), ("affected_share_ec", "affected_share_e5"),
             ("disconnected_share", "disconnected_demand_share"), ("represented_od_demand_ec", "represented_od_demand_e5"), ("mean_detour_ratio", "detour_ratio"),
             ("ranking_tier_ec", "ranking_tier_e5"), ("consequence_rank_in_family_ec", "consequence_rank_in_family_e5")]
    for a, b in pairs:
        x, y = m[a].astype(float), m[b].astype(float)
        assert ((x == y) | (x.isna() & y.isna())).all(), f"{a} != {b}"
    assert (m["coverage_status"] == m["disruption_population_status"]).all()
    assert ((m["disparity_status"] == m["demand_disparity_status"]) | (m["disparity_status"].isna() & m["demand_disparity_status"].isna())).all()
    out = pd.DataFrame({"mode": m["mode"], "day": m["day"], "slot": m["slot"].astype(int), "period": m["period_ec"], "origin_station_id": m["origin_station_id"], "dest_station_id": m["dest_station_id"],
                        "origin_name": m["origin_name"], "dest_name": m["dest_name"], "line_codes": m["line_codes_ec"], "distance_km": m["physical_distance_km"]})
    for c, src in CONS_COLS:
        want = {"population_status": "disruption_population_status"}.get(c, c)
        pref, other = ("_e5", "_ec") if src == "e5" else ("_ec", "_e5")
        col = next(x for x in (want + pref, want + other, want) if x in m.columns)
        out[c] = m[col].values
    out["edge_id"] = [edge_id(a, b, c) for a, b, c in zip(out["mode"], out["origin_station_id"], out["dest_station_id"])]
    return out


# ── files ─────────────────────────────────────────────────────────────────────

def edge_dimension(t: pd.DataFrame, hashes: dict) -> dict:
    g = t.groupby("edge_id", sort=False)
    assert (g.distance_km.nunique(dropna=False) <= 1).all() and (g.line_codes.nunique() == 1).all(), "edge attributes vary between families"
    d = t.drop_duplicates("edge_id")
    d = d.assign(_m=d["mode"].map(MODES.index)).sort_values(["_m", "origin_station_id", "dest_station_id"])
    cols = ["edge_id", "mode", "origin_station_id", "origin_name", "dest_station_id", "dest_name", "line_codes", "distance_km"]
    rows = [[_v(r[c]) for c in cols] for r in d.to_dict("records")]
    meta = _meta("edges", "one row per directed physical edge (mode, origin, destination)", _source(["disruption/edge_consequence_2019.csv", "05_DISRUPTION_EDGE_EVIDENCE.csv"], hashes),
                 {"edge_id": "mode:origin_station_id>dest_station_id (stable, directed; reciprocal edges are separate)", "distance_unit": "km"})
    return {"meta": meta, "columns": cols, "rows": rows}


def consequence(t: pd.DataFrame, day: str, mode: str, hashes: dict) -> dict:
    s = t[(t.day == day) & (t["mode"] == mode)]
    assert len(s), (day, mode)
    s = s.assign(_o=s.edge_id.map({e: i for i, e in enumerate(t.drop_duplicates("edge_id").sort_values(["mode", "origin_station_id", "dest_station_id"]).edge_id)}))
    s = s.sort_values(["slot", "_o"])
    cols = ["edge_id", "slot", "period"] + [c for c, _ in CONS_COLS]
    rows = []
    for r in s.to_dict("records"):
        row = []
        for c in cols:
            x = _v(r[c])
            row.append(None if x is None else (int(x) if c in INT_COLS else x))
        rows.append(row)
    meta = _meta("consequence", "one row per directed edge x period (slot 1-6) of one day type and mode", _source(["disruption/edge_consequence_2019.csv", "05_DISRUPTION_EDGE_EVIDENCE.csv"], hashes),
                 {"day": day, "mode": mode, "edge_dimension": "disruption-edges.json (join on edge_id)",
                  "disparity": "demand_disparity_* = outgoing-v1 Disparity of the edge's Demand weight (TESTABLE edges only; significance = 1 - alpha_out); null for edges without Demand weight and for NOT_TESTABLE edges",
                  "ranks": "demand_rank / service_rank = dense rank (1 = largest) of passenger_flow / service_frequency within the family; consequence_rank_in_family as frozen in the source",
                  "ranking_tier": "1 = strands passengers, 2 = no stranded passengers (frozen source tiers); population_status = STRANDS_PASSENGERS | FULLY_REROUTABLE | NO_AFFECTED_JOURNEYS"})
    return {"meta": meta, "columns": cols, "rows": rows}


def families(fam: pd.DataFrame, hashes: dict) -> dict:
    assert set(fam.product_state) == {PRODUCT_STATE} and len(fam) == 72 and not fam.duplicated(["mode", "day", "slot"]).any()
    cols = ["mode", "day", "slot", "period"] + [c for c in fam.columns if c not in ("product_state", "dataset", "year", "mode", "day", "slot", "period")]
    f = fam.assign(_m=fam["mode"].map(MODES.index)).sort_values(["_m", "day", "slot"])
    ints = {c for c in cols if pd.api.types.is_integer_dtype(fam[c])}
    rows = [[(None if _v(r[c]) is None else (int(r[c]) if c in ints else _v(r[c]))) for c in cols] for r in f.to_dict("records")]
    meta = _meta("families", "one row per family (mode x day x period): 72", _source(["05A_DISRUPTION_FAMILY_SUMMARY.csv"], hashes),
                 {"summary_columns": "n_* = edge counts of the family; *_min/_p25/_median/_p75/_max = distribution of the edge values over the family edges with a value (nulls excluded); *_distinct_values and *_max_tie_share = tie diagnostics"})
    return {"meta": meta, "columns": cols, "rows": rows}


def association(ca: pd.DataFrame, hashes: dict) -> dict:
    assert set(ca.product_state) == {PRODUCT_STATE} and not ca.duplicated(["mode", "day", "slot", "comparison"]).any()
    cols = ["mode", "day", "slot", "period", "comparison", "tau_b", "status", "n_common", "n_family_edges", "n_excluded_from_common", "ties_note"]
    c = ca.assign(_m=ca["mode"].map(MODES.index)).sort_values(["_m", "day", "slot", "comparison"])
    rows = []
    for r in c.to_dict("records"):
        rows.append([r["mode"], r["day"], int(r["slot"]), r["period"], r["comparison"], _v(r["tau_b"]), r["status"], int(r["n_common"]), int(r["n_family_edges"]), int(r["n_excluded_from_common"]), _v(r["ties_note"])])
    meta = _meta("association", "one row per family (72) x comparison (24): Kendall tau-b between two edge-level columns of the family", _source(["disruption/consequence_alignment_2019.csv"], hashes),
                 {"tau_b": "Kendall tau-b (tie-adjusted) on the edges with a value in both columns (n_common); null when undefined (status UNDEFINED); never zero",
                  "reading": "descriptive association within the 2019 closure-v1 scenario; not prediction, not causal"})
    return {"meta": meta, "columns": cols, "rows": rows}


CASE_METRICS = ["passenger_flow", "demand_rank", "demand_disparity_significance", "demand_disparity_rank", "service_frequency", "affected_passengers", "affected_share", "PHL", "mean_delay",
                "detour_ratio", "disconnected_passengers", "disconnected_share", "ranking_tier"]


def cases(ledger: pd.DataFrame, c6: pd.DataFrame, t: pd.DataFrame, hashes: dict) -> dict:
    out = []
    for case_id, rule in APPROVED:
        L = ledger[ledger.case_id == case_id]
        assert len(L) == 1 and L.selection_rule.iloc[0] == rule, case_id
        L = L.iloc[0]
        c = c6[(c6["mode"] == L["mode"]) & (c6.day == L["day"]) & (c6.period == L["period"]) & (c6.origin == L["origin"]) & (c6.destination == L["destination"]) & (c6.selection_rule == rule)]
        assert len(c) == 1, f"approved case not found by its rule: {case_id}"
        c = c.iloc[0]
        e = t[(t["mode"] == L["mode"]) & (t.day == L["day"]) & (t.period == L["period"]) & (t.origin_name == L["origin"]) & (t.dest_name == L["destination"])]
        assert len(e) == 1, case_id
        e = e.iloc[0]
        out.append({"case_id": case_id, "purpose": L["purpose"], "interpretation": L["interpretation"], "caveat": L["caveat"], "reading_note": CASE_NOTES[case_id],
                    "evidence_label": CASE_LABEL.get(case_id), "selection_rule": rule, "rule_definition": c["rule_definition"], "rule_matches_in_population": int(c["rule_matches_in_population"]),
                    "population_edges": int(c["population_edges"]), "rank_within_rule": int(c["rank_within_case_type"]), "reason_selected": c["reason_selected"],
                    "scope": f"nbt19, {L['day']}, {L['period']}, {L['mode']}, within-mode closure-v1", "mode": L["mode"], "day": L["day"], "period": L["period"], "slot": int(e["slot"]),
                    "edge_id": e["edge_id"], "origin_station_id": e["origin_station_id"], "origin_name": L["origin"], "dest_station_id": e["dest_station_id"], "dest_name": L["destination"],
                    "line_codes": c["line_codes"], "consequence_file": f"disruption-consequence-{L['day'].lower()}-{L['mode']}.json",
                    "metrics": {k: (None if _v(c[k]) is None else (int(c[k]) if k in ("demand_rank", "demand_disparity_rank", "service_frequency", "ranking_tier") else _v(c[k]))) for k in CASE_METRICS}})
    cols = ["case_id", "mode", "day", "period", "slot", "edge_id"]
    meta = _meta("cases", "the four approved representative cases (deterministic rule selection, not hand-picked)", _source(["06_REPRESENTATIVE_CASES.csv", "REPRESENTATIVE_CASES_FINAL.csv"], hashes),
                 {"approved_cases": [c for c, _ in APPROVED], "case_rule": "each case is the member of the frozen deterministic rule population selected by its approved rule (see rule_definition); the cases are rule-selected examples, not universal exemplars or a ranking of risk",
                  "metrics_units": "PHL = passenger-hours lost (reroutable journeys only); mean_delay = mean additional minutes of rerouting passengers (null when none can reroute); disconnected_share = disconnected passengers / represented OD demand of the family",
                  "not_approved": "no further case is exported; no case is approved for F01, F06 or F07; Hammersmith -> Barons Court is not approved"})
    return {"meta": meta, "columns": cols, "cases": out, "rows": [[o[k] for k in cols] for o in out]}


def build(e5, ec, ca, fam, c6, ledger, hashes) -> dict[str, dict]:
    t = join_edges(e5, ec)
    docs = {"disruption-edges.json": edge_dimension(t, hashes)}
    for day in DAYS:
        for mode in MODES:
            docs[f"disruption-consequence-{day.lower()}-{mode}.json"] = consequence(t, day, mode, hashes)
    docs["disruption-families.json"] = families(fam, hashes)
    docs["disruption-association.json"] = association(ca, hashes)
    docs["disruption-cases.json"] = cases(ledger, c6, t, hashes)
    return docs


def dumps(doc: dict) -> str:
    return json.dumps(doc, separators=(",", ":"), ensure_ascii=False, allow_nan=False) + "\n"


def release_entry(docs: dict[str, dict]) -> dict:
    """Additive manifest entry (`disruption`): present only when the files are meant to be visible to the frontend."""
    return {"schema_version": SCHEMA_VERSION, "product_version": MODEL_VERSION, "product_state": PRODUCT_STATE, "dataset": DATASET,
            "files": {k: len(v["rows"]) for k, v in docs.items()}}
