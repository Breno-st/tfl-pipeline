"""
NUMBAT ingestion core (pure pandas + openpyxl, no Spark) — used by the Fabric notebook
`ingest_numbat.Notebook` and runnable locally for tests.

Reads one dataset (one NUMBAT year): the day-type output workbooks plus the Oasis reference, and
returns tidy frames keyed the same way as the tfl warehouse schema (see sql/v2/README.md):

  links            one row per NUMBAT link (line-level), passengers per timeband and per QHR slot
  stations         station complexes (NLC) with entries/exits per timeband and per QHR slot

Rules (the project invariants / the Phase 1 report):
  - header row found by content ('From NLC' / 'NLC'), QHR columns by regex, timeband names trimmed
  - lines matched by the code after '@' in Link (names change across years), never by name
  - Elizabeth line (EZL) and trams (TRM) are out of scope
"""
from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path

import openpyxl
import pandas as pd

QHR_RE = re.compile(r"^\d{4}-\d{4}$")
TIMEBANDS = ["Early", "AM Peak", "Midday", "PM Peak", "Evening", "Late"]
# NUMBAT output timeband -> project period (tfl.Dim_Slot code); 'Early' column = 05:00–07:00 = Morning
BAND_TO_PERIOD = {"Early": "Morning", "AM Peak": "AM Peak", "Midday": "Midday",
                  "PM Peak": "PM Peak", "Evening": "Evening", "Late": "Late"}
LINE_MODE = {  # tfl.Dim_Line (in-scope NUMBAT line codes)
    "BAK": "tube", "CEN": "tube", "DIS": "tube", "HAM": "tube", "JUB": "tube", "MET": "tube",
    "NOR": "tube", "PIC": "tube", "VIC": "tube", "WAC": "tube",
    "ELL": "overground", "GOB": "overground", "NLL": "overground", "URL": "overground",
    "WAG": "overground", "WEL": "overground",
    "DLR": "dlr",
}
OUT_OF_SCOPE_LINES = {"EZL", "TRM"}
MODE_CODE = {"tube": "LU", "overground": "LO", "dlr": "DLR"}   # fallback station ids MNLC<n>-<code>
# Corrections to the legacy 2019 crosswalk (reference/station_nlc_2019.csv, kept as the 2019 record):
#  - NLC 781 is Heathrow Terminal 4 LU (Oasis), not Monument: the legacy OD files mislabelled it and the
#    2019 basegraph had no Heathrow T4. From 2020 NLC 781 resolves through Oasis like any new station.
#  - Monument is the District / Circle-H&C side of the Bank & Monument complex (NUMBAT NLC 513): links
#    of those lines use the Monument station id; the complex entries/exits stay on Bank (no double count).
XWALK_DROP = {(781, "tube")}
LINE_PLATFORM = {(513, "DIS"): "940GZZLUMMT", (513, "HAM"): "940GZZLUMMT"}   # (complex NLC, line) → station
# Oasis coordinate errors (MNLC → lat, lon): longitude sign flipped for the Northern line extension
# stations (Oasis has +0.1285 / +0.142, i.e. south-east London).
COORD_FIX = {831: (51.4800, -0.1285),    # Nine Elms
             832: (51.4795, -0.1420)}    # Battersea Power Station
NEW_EDGE_MAX_KM = 6.0                    # DQ: an edge touching a new station longer than this = bad coordinates
FILE_RE = re.compile(r"^NBT(\d{2})(MTT|MON|TWT|FRI|SAT|SUN)_Outputs\.xlsx$", re.I)


@dataclass(frozen=True)
class OutputFile:
    path: Path
    year: int
    day_code: str


def find_outputs(folder: Path) -> list[OutputFile]:
    """NBT<yy><DAY>_Outputs.xlsx files in a year folder (any casing of 'Outputs')."""
    out = []
    for p in sorted(Path(folder).iterdir()):
        m = FILE_RE.match(p.name)
        if m:
            out.append(OutputFile(p, 2000 + int(m.group(1)), m.group(2).upper()))
    return out


def _read_sheet(wb, sheet: str, key_col: str) -> pd.DataFrame:
    """Rows below the header row that contains `key_col`; header cells stripped."""
    rows = wb[sheet].iter_rows(values_only=True)
    header = None
    for _ in range(20):
        r = next(rows)
        cells = [str(c).strip() if c is not None else "" for c in r]
        if key_col in cells:
            header = cells
            break
    if header is None:
        raise ValueError(f"{sheet}: header row with '{key_col}' not found")
    data = [r for r in rows if r and r[0] is not None]
    df = pd.DataFrame(data, columns=header[: len(data[0])] if data else header)
    return df.loc[:, [c for c in df.columns if c]]


def _numeric(df: pd.DataFrame, cols: list[str]) -> pd.DataFrame:
    df[cols] = df[cols].apply(pd.to_numeric, errors="coerce").fillna(0.0)
    return df


def read_outputs(f: OutputFile) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return (links, stations) for one day-type workbook."""
    wb = openpyxl.load_workbook(f.path, read_only=True, data_only=True)
    try:
        ll = _read_sheet(wb, "Link_Loads", "From NLC")
        ent = _read_sheet(wb, "Station_Entries", "NLC")
        ext = _read_sheet(wb, "Station_Exits", "NLC")
    finally:
        wb.close()

    qhr = [c for c in ll.columns if QHR_RE.match(c)]
    if len(qhr) != 96 or any(t not in ll.columns for t in TIMEBANDS):
        raise ValueError(f"{f.path.name}: expected 6 timebands + 96 QHR columns, got {len(qhr)} QHR")
    ll = ll[ll["Link"].astype(str).str.contains("@")].copy()
    ll["line_code"] = ll["Link"].astype(str).str.split("@").str[-1].str.strip().str.upper()
    links = pd.DataFrame({
        "link": ll["Link"].astype(str).str.strip(),
        "line_code": ll["line_code"],
        "line_name": ll["Line"].astype(str).str.strip(),
        "dir": ll["Dir"].astype(str).str.strip(),
        "from_nlc": pd.to_numeric(ll["From NLC"], errors="coerce").astype("Int64"),
        "from_name": ll["From Station"].astype(str).str.strip(),
        "to_nlc": pd.to_numeric(ll["To NLC"], errors="coerce").astype("Int64"),
        "to_name": ll["To Station"].astype(str).str.strip(),
    })
    links = pd.concat([links, _numeric(ll[TIMEBANDS + qhr].copy(), TIMEBANDS + qhr)], axis=1)
    links.insert(0, "day_code", f.day_code)

    def station_side(df, kind):
        q = [c for c in df.columns if QHR_RE.match(c)]
        df = df[pd.to_numeric(df["NLC"], errors="coerce").notna()].copy()
        base = pd.DataFrame({"nlc": pd.to_numeric(df["NLC"]).astype("Int64"),
                             "name": df["Station"].astype(str).str.strip()})
        vals = _numeric(df[TIMEBANDS + q].copy(), TIMEBANDS + q)
        vals.columns = [f"{kind}:{c}" for c in vals.columns]
        return pd.concat([base, vals], axis=1)

    stations = station_side(ent, "entries").merge(station_side(ext, "exits"), on=["nlc", "name"], how="outer")
    stations.insert(0, "day_code", f.day_code)
    return links, stations


# ── Oasis reference (crosswalks + coordinates) ──────────────────────────────

def read_oasis(path: Path) -> dict[str, pd.DataFrame]:
    """Stations (MasterNLC → name, lat, lon), NLC-MNLC (child → master), Stn-Naptan (MNLC → primary NaPTAN)."""
    wb = openpyxl.load_workbook(path, read_only=True, data_only=True)
    try:
        st = _read_sheet(wb, "Stations", "MasterNLC")
        nm = _read_sheet(wb, "NLC-MNLC", "ChildNLC")
        nap = _read_sheet(wb, "Stn-Naptan", "MasterNLC")
    finally:
        wb.close()
    stations = pd.DataFrame({
        "mnlc": pd.to_numeric(st["MasterNLC"], errors="coerce").astype("Int64"),
        "masc": st["MasterASC"].astype(str).str.strip(),
        "name": st["UniqueStationName"].astype(str).str.strip(),
        "lat": pd.to_numeric(st["Latitude"], errors="coerce"),
        "lon": pd.to_numeric(st["Longitude"], errors="coerce"),
    }).dropna(subset=["mnlc"])
    child = pd.DataFrame({
        "nlc": pd.to_numeric(nm["ChildNLC"], errors="coerce").astype("Int64"),
        "mnlc": pd.to_numeric(nm["MasterNLC"], errors="coerce").astype("Int64"),
    }).dropna()
    naptan = pd.DataFrame({
        "mnlc": pd.to_numeric(nap["MasterNLC"], errors="coerce").astype("Int64"),
        "naptan": nap["PrimaryNaptanStopArea"].astype(str).str.strip(),
    }).dropna()
    return {"stations": stations, "child": child, "naptan": naptan}


# ── Geometry ─────────────────────────────────────────────────────────────────

def geodesic_km(lat1, lon1, lat2, lon2) -> float:
    """WGS-84 ellipsoidal distance (Vincenty inverse), km — matches the legacy (geopy) distances."""
    import math
    a, f = 6378137.0, 1 / 298.257223563
    b = (1 - f) * a
    if lat1 == lat2 and lon1 == lon2:
        return 0.0
    L = math.radians(lon2 - lon1)
    U1, U2 = math.atan((1 - f) * math.tan(math.radians(lat1))), math.atan((1 - f) * math.tan(math.radians(lat2)))
    sinU1, cosU1, sinU2, cosU2 = math.sin(U1), math.cos(U1), math.sin(U2), math.cos(U2)
    lam = L
    for _ in range(200):
        sinl, cosl = math.sin(lam), math.cos(lam)
        sin_s = math.hypot(cosU2 * sinl, cosU1 * sinU2 - sinU1 * cosU2 * cosl)
        cos_s = sinU1 * sinU2 + cosU1 * cosU2 * cosl
        sigma = math.atan2(sin_s, cos_s)
        sin_a = cosU1 * cosU2 * sinl / sin_s
        cos2a = 1 - sin_a ** 2
        cos2sm = cos_s - 2 * sinU1 * sinU2 / cos2a if cos2a else 0.0
        C = f / 16 * cos2a * (4 + f * (4 - 3 * cos2a))
        prev = lam
        lam = L + (1 - C) * f * sin_a * (sigma + C * sin_s * (cos2sm + C * cos_s * (-1 + 2 * cos2sm ** 2)))
        if abs(lam - prev) < 1e-12:
            break
    u2 = cos2a * (a * a - b * b) / (b * b)
    A = 1 + u2 / 16384 * (4096 + u2 * (-768 + u2 * (320 - 175 * u2)))
    B = u2 / 1024 * (256 + u2 * (-128 + u2 * (74 - 47 * u2)))
    ds = B * sin_s * (cos2sm + B / 4 * (cos_s * (-1 + 2 * cos2sm ** 2)
                                         - B / 6 * cos2sm * (-3 + 4 * sin_s ** 2) * (-3 + 4 * cos2sm ** 2)))
    return b * A * (sigma - ds) / 1000.0


# ── Dataset build (one NUMBAT year → staging frames + DQ findings) ───────────

EXPECTED_DAYS = {True: ["MTT", "FRI", "SAT", "SUN"], False: ["MON", "TWT", "FRI", "SAT", "SUN"]}
# QHR column ranges of each output timeband (verified: bands = sums of these slots, Late = 22:00–05:00)
BAND_QHR = {"Early": (0, 8), "AM Peak": (8, 20), "Midday": (20, 44), "PM Peak": (44, 56),
            "Evening": (56, 68), "Late": (68, 96)}


def build_dataset(year: int, folder: Path, oasis_path: Path, seed_csv: Path) -> dict[str, pd.DataFrame]:
    """
    Returns staging frames (all carry dataset_id):
      stations         station_id, mode, name, lat, lon, mnlc, masc, coord_source   (every station in use)
      line_names       line_code, line_name
      link_loads       day_code, mode, origin_station_id, dest_station_id, line_code, link,
                       granularity, slot_code, passengers                          (raw, line level)
      edges            mode, origin_station_id, dest_station_id, distance_km, line_codes
      station_activity station_id, mode, day_code, granularity, slot_code, entries, exits
      dq               check_name, severity, detail, value
    """
    dataset_id = f"nbt{year % 100:02d}"
    dq: list[dict] = []

    def finding(check, severity, detail, value=None):
        dq.append({"check_name": check, "severity": severity, "detail": str(detail)[:400],
                   "value": None if value is None else float(value)})

    files = find_outputs(folder)
    days = [f.day_code for f in files]
    expected = EXPECTED_DAYS[year <= 2021]
    finding("day_types", "error" if sorted(days) != sorted(expected) else "info",
            f"found {days}, expected {expected}", len(days))

    seed = pd.read_csv(seed_csv)
    oasis = read_oasis(oasis_path)
    child = dict(zip(oasis["child"].nlc.astype(int), oasis["child"].mnlc.astype(int)))
    o_st = oasis["stations"].drop_duplicates("mnlc").set_index(oasis["stations"].drop_duplicates("mnlc").mnlc.astype(int))
    o_nap = dict(zip(oasis["naptan"].mnlc.astype(int), oasis["naptan"].naptan))
    xwalk = {(int(r.nlc), r.mode): r.station_id for r in seed.itertuples() if (int(r.nlc), r.mode) not in XWALK_DROP}
    taken = set(seed.station_id)
    platform_nlc = {sid: nlc for (nlc, _), sid in LINE_PLATFORM.items()}
    new_stations: dict[tuple[int, str], dict] = {}

    def resolve(nlc: int, mode: str, line: str):
        if (nlc, line) in LINE_PLATFORM:
            return LINE_PLATFORM[(nlc, line)]
        if (nlc, mode) in xwalk:
            return xwalk[(nlc, mode)]
        if (nlc, mode) in new_stations:
            return new_stations[(nlc, mode)]["station_id"]
        mnlc = child.get(nlc, nlc)
        if mnlc not in o_st.index:
            return None
        row = o_st.loc[mnlc]
        lat, lon = COORD_FIX.get(mnlc, (row["lat"], row["lon"]))
        naptan = o_nap.get(mnlc)
        sid = naptan if naptan and naptan not in taken else f"MNLC{mnlc}-{MODE_CODE[mode]}"
        assert len(sid) <= 16, f"station_id {sid!r} exceeds VARCHAR(16) in the warehouse"
        taken.add(sid)
        new_stations[(nlc, mode)] = {"station_id": sid, "mode": mode, "name": row["name"], "lat": lat,
                                     "lon": lon, "mnlc": mnlc, "masc": row["masc"], "coord_source": "oasis"}
        return sid

    link_frames, station_frames, names = [], [], []
    for f in files:
        links, st = read_outputs(f)
        qhr = [c for c in links.columns if QHR_RE.match(c)]
        q = links[qhr].to_numpy()
        band_err = max(float((links[b] - q[:, i:j].sum(1)).abs().max()) for b, (i, j) in BAND_QHR.items())
        finding("timeband_vs_qhr", "error" if band_err > 0.5 else "info", f"{f.day_code} max |band - sum(qhr)|", band_err)

        unknown = sorted(set(links.line_code) - set(LINE_MODE) - OUT_OF_SCOPE_LINES)
        if unknown:
            finding("unknown_line_codes", "error", f"{f.day_code}: {unknown}", len(unknown))
        links = links[links.line_code.isin(LINE_MODE)].copy()
        links["mode"] = links.line_code.map(LINE_MODE)
        links["origin_station_id"] = [resolve(int(n), m, c) for n, m, c in zip(links.from_nlc, links["mode"], links.line_code)]
        links["dest_station_id"] = [resolve(int(n), m, c) for n, m, c in zip(links.to_nlc, links["mode"], links.line_code)]
        bad = links[links.origin_station_id.isna() | links.dest_station_id.isna()]
        if len(bad):
            finding("unresolved_nlc", "error",
                    f"{f.day_code}: {sorted(set(bad.from_name) | set(bad.to_name))[:20]}", len(bad))
        links = links.dropna(subset=["origin_station_id", "dest_station_id"])
        finding("links_in_scope", "info", f"{f.day_code} NUMBAT links in scope", len(links))
        names.append(links[["line_code", "line_name"]])

        ids = ["day_code", "mode", "origin_station_id", "dest_station_id", "line_code", "link"]
        per = links[ids + TIMEBANDS].melt(ids, var_name="slot_code", value_name="passengers")
        per["slot_code"] = per.slot_code.map(BAND_TO_PERIOD)
        per["granularity"] = "period"
        qh = links[ids + qhr].melt(ids, var_name="slot_code", value_name="passengers")
        qh["granularity"] = "qhr"
        link_frames += [per, qh]

        # station activity: complex (NLC) totals assigned to each mode's station at that NLC
        used = pd.concat([
            links[["from_nlc", "mode", "origin_station_id"]].set_axis(["nlc", "mode", "station_id"], axis=1),
            links[["to_nlc", "mode", "dest_station_id"]].set_axis(["nlc", "mode", "station_id"], axis=1),
        ]).drop_duplicates()
        used = used[~used.station_id.isin(platform_nlc)]          # complex counts stay on the main station
        used["nlc"] = used.nlc.astype(int)
        st = st.assign(nlc=st.nlc.astype(int))
        sa = used.merge(st, on="nlc", how="left", indicator=True)
        missing = sa[sa["_merge"] == "left_only"]
        if len(missing):
            finding("station_without_counts", "warning", f"{f.day_code}: {sorted(missing.station_id)[:20]}", len(missing))
        sa = sa[sa["_merge"] == "both"]
        ent = st[[f"entries:{c}" for c in qhr]].to_numpy().sum()
        ext = st[[f"exits:{c}" for c in qhr]].to_numpy().sum()
        finding("entries_vs_exits", "info", f"{f.day_code} network entries / exits", ent / ext if ext else None)
        for gran, cols in (("period", TIMEBANDS), ("qhr", qhr)):
            for c in cols:
                station_frames.append(pd.DataFrame({
                    "station_id": sa.station_id.to_numpy(), "mode": sa["mode"].to_numpy(), "day_code": f.day_code,
                    "granularity": gran, "slot_code": BAND_TO_PERIOD.get(c, c),
                    "entries": sa[f"entries:{c}"].to_numpy(), "exits": sa[f"exits:{c}"].to_numpy()}))

    link_loads = pd.concat(link_frames, ignore_index=True)
    station_activity = pd.concat(station_frames, ignore_index=True)

    # stations in use: legacy coordinates for known ids, Oasis for new ones
    in_use = pd.concat([
        link_loads[["origin_station_id", "mode"]].set_axis(["station_id", "mode"], axis=1),
        link_loads[["dest_station_id", "mode"]].set_axis(["station_id", "mode"], axis=1),
    ]).drop_duplicates()
    seed_idx = seed.set_index("station_id")
    by_id = {v["station_id"]: v for v in new_stations.values()}
    rows = []
    for sid, mode in in_use.itertuples(index=False):
        if sid in seed_idx.index:
            r = seed_idx.loc[sid]
            nlc = platform_nlc.get(sid, int(r.nlc))
            mnlc = child.get(nlc, nlc)
            rows.append({"station_id": sid, "mode": mode, "name": r["name"], "lat": r.lat, "lon": r.lon, "mnlc": mnlc,
                         "masc": o_st.at[mnlc, "masc"] if mnlc in o_st.index else None, "coord_source": "legacy_api"})
        else:
            rows.append(by_id[sid])
    stations = pd.DataFrame(rows)
    for v in new_stations.values():
        finding("new_station", "info", f"{v['mode']} {v['station_id']} {v['name']} (MNLC {v['mnlc']})")
    if stations[["lat", "lon"]].isna().any().any():
        finding("station_coords", "error", "stations without coordinates", int(stations.lat.isna().sum()))

    co = stations.set_index("station_id")
    edges = (link_loads[link_loads.granularity == "period"]
             .groupby(["mode", "origin_station_id", "dest_station_id"])["line_code"]
             .agg(lambda s: ",".join(sorted(set(s)))).reset_index().rename(columns={"line_code": "line_codes"}))
    edges["distance_km"] = [geodesic_km(co.at[o, "lat"], co.at[o, "lon"], co.at[d, "lat"], co.at[d, "lon"])
                            for o, d in zip(edges.origin_station_id, edges.dest_station_id)]
    new_ids = {v["station_id"] for v in new_stations.values()}
    far = edges[(edges.origin_station_id.isin(new_ids) | edges.dest_station_id.isin(new_ids))
                & (edges.distance_km > NEW_EDGE_MAX_KM)]
    if len(far):
        finding("new_station_coords", "error", "edges of new stations longer than "
                f"{NEW_EDGE_MAX_KM} km (check Oasis coordinates / COORD_FIX): "
                + ", ".join(f"{o}>{d} {k:.1f} km" for o, d, k in zip(far.origin_station_id, far.dest_station_id,
                                                                      far.distance_km)), len(far))
    finding("edges", "info", f"directed edges ({int(edges.line_codes.str.contains(',').sum())} served by several lines)",
            len(edges))

    line_names = (pd.concat(names).groupby("line_code")["line_name"]
                  .agg(lambda s: s.value_counts().index[0]).reset_index())

    out = {"stations": stations, "line_names": line_names, "link_loads": link_loads, "edges": edges,
           "station_activity": station_activity, "dq": pd.DataFrame(dq)}
    for df in out.values():
        df.insert(0, "dataset_id", dataset_id)
    return out


# ── Service (train frequencies), 2019 only ──────────────────────────────────

def _build_link19(folder: Path, seed_csv: Path, sheet: str, val: str, key: str, pre: str, unit: str) -> dict[str, pd.DataFrame]:
    """
    One link-level sheet (Link_Frequencies or Link_Loads, same layout) of the 2019 workbooks → line-level rows, nbt19 only,
    never mixed into the frozen 2019 tables:
      <key>       day_code, mode, origin_station_id, dest_station_id, line_code, link, granularity, slot_code, <val>
      dq          check_name, severity, detail, value
    Stations resolve through the legacy 2019 crosswalk exactly as the frozen 2019 edges did (no 2020+ corrections:
    NLC 781 and the Bank/Monument platform rule are 2020+ only). Counts are additive: a period is the sum of its
    quarter-hours and the Total column is the sum of the periods (checked per workbook).
    """
    dq: list[dict] = []

    def finding(check, severity, detail, value=None):
        dq.append({"check_name": check, "severity": severity, "detail": str(detail)[:400],
                   "value": None if value is None else float(value)})

    seed = pd.read_csv(seed_csv)
    xwalk = {(int(r.nlc), r.mode): r.station_id for r in seed.itertuples()}
    frames = []
    for f in find_outputs(folder):
        wb = openpyxl.load_workbook(f.path, read_only=True, data_only=True)
        try:
            lf = _read_sheet(wb, sheet, "From NLC")
        finally:
            wb.close()
        qhr = [c for c in lf.columns if QHR_RE.match(c)]
        if len(qhr) != 96 or any(t not in lf.columns for t in TIMEBANDS):
            raise ValueError(f"{f.path.name}: {sheet} needs 6 timebands + 96 QHR columns, got {len(qhr)} QHR")
        lf = lf[lf["Link"].astype(str).str.contains("@")].copy()
        lf["line_code"] = lf["Link"].astype(str).str.split("@").str[-1].str.strip().str.upper()
        lf = lf[lf.line_code.isin(LINE_MODE)].copy()
        lf = _numeric(lf, TIMEBANDS + qhr + ["Total"]).copy()
        q = lf[qhr].to_numpy()
        band_err = max(float((lf[b] - q[:, i:j].sum(1)).abs().max()) for b, (i, j) in BAND_QHR.items())
        total_err = float((lf["Total"] - lf[TIMEBANDS].sum(axis=1)).abs().max())
        finding(f"{pre}_timeband_vs_qhr", "error" if band_err > 0.5 else "info", f"{f.day_code} max |band - sum(qhr)|", band_err)
        finding(f"{pre}_total_vs_bands", "error" if total_err > 0.5 else "info", f"{f.day_code} max |Total - sum(bands)|", total_err)
        lf["mode"] = lf.line_code.map(LINE_MODE)
        lf["from_nlc"] = pd.to_numeric(lf["From NLC"], errors="coerce").astype("Int64")
        lf["to_nlc"] = pd.to_numeric(lf["To NLC"], errors="coerce").astype("Int64")
        lf["origin_station_id"] = [xwalk.get((int(n), m)) for n, m in zip(lf.from_nlc, lf["mode"])]
        lf["dest_station_id"] = [xwalk.get((int(n), m)) for n, m in zip(lf.to_nlc, lf["mode"])]
        bad = lf[lf.origin_station_id.isna() | lf.dest_station_id.isna()]
        if len(bad):   # not in the frozen 2019 network (e.g. Battersea Park): the Service graph must use the same edges
            finding(f"{pre}_not_in_2019_network", "warning",
                    f"{f.day_code}: {len(bad)} link(s) dropped, {float(bad['Total'].sum()):.0f} {unit}/day: "
                    + ", ".join(sorted(set(bad['Link'].astype(str)))[:6]), len(bad))
        lf = lf.dropna(subset=["origin_station_id", "dest_station_id"]).copy()
        finding(f"{pre}_links_in_scope", "info", f"{f.day_code} {sheet} links in scope", len(lf))
        lf["link"] = lf["Link"].astype(str).str.strip()
        ids = ["mode", "origin_station_id", "dest_station_id", "line_code", "link"]
        per = lf[ids + TIMEBANDS].melt(ids, var_name="slot_code", value_name=val)
        per["slot_code"] = per.slot_code.map(BAND_TO_PERIOD)
        per["granularity"] = "period"
        qh = lf[ids + qhr].melt(ids, var_name="slot_code", value_name=val)
        qh["granularity"] = "qhr"
        both = pd.concat([per, qh], ignore_index=True)
        both.insert(0, "day_code", f.day_code)
        frames.append(both)
    link_freq = pd.concat(frames, ignore_index=True)
    out = {key: link_freq, "dq": pd.DataFrame(dq)}
    for df in out.values():
        df.insert(0, "dataset_id", "nbt19")
    return out


def build_freq19(folder: Path, seed_csv: Path) -> dict[str, pd.DataFrame]:
    """Service input: Link_Frequencies (trains per link and period / quarter-hour) → {"link_freq", "dq"} (see _build_link19)."""
    return _build_link19(folder, seed_csv, "Link_Frequencies", "trains", "link_freq", "freq", "trains")


def build_loads19(folder: Path, seed_csv: Path) -> dict[str, pd.DataFrame]:
    """Raw passenger loads per link, period and quarter-hour of the 2019 workbooks, summed later over lines: the edge weights
    of the 2019 traffic communities (never the normalised KPI) → {"link_load", "dq"} (see _build_link19)."""
    return _build_link19(folder, seed_csv, "Link_Loads", "passengers", "link_load", "load", "passengers")


# ── Service (train frequencies), 2020 onwards ───────────────────────────────

def build_freq(year: int, folder: Path, link_loads: pd.DataFrame) -> dict[str, pd.DataFrame]:
    """
    Link_Frequencies of one year (2020+) → {"link_freq", "dq"}, line level, same columns as build_freq19:
      link_freq   day_code, mode, origin_station_id, dest_station_id, line_code, link, granularity, slot_code, trains
    Stations are NOT resolved again: Link_Frequencies and Link_Loads share their NUMBAT `Link` code (origin, destination and
    line), so each frequency row takes the (mode, origin, destination) that build_dataset gave that very link in
    `link_loads`. Service therefore lives on exactly the stations and edges of the dataset's traffic. Frequency links that
    are not in the loads are dropped and reported. Counts are additive (period = sum of its quarter-hours, Total = sum of
    the periods; both checked per workbook).
    """
    dq: list[dict] = []

    def finding(check, severity, detail, value=None):
        dq.append({"check_name": check, "severity": severity, "detail": str(detail)[:400],
                   "value": None if value is None else float(value)})

    lm = link_loads[["day_code", "link", "mode", "origin_station_id", "dest_station_id", "line_code"]].drop_duplicates()
    per_link = lm.drop_duplicates(["link", "mode", "origin_station_id", "dest_station_id", "line_code"])
    amb = per_link.groupby("link").size()
    if (amb > 1).any():
        raise ValueError(f"{(amb > 1).sum()} NUMBAT link code(s) map to several station pairs, e.g. {list(amb[amb > 1].index[:3])}")
    link_map = per_link.set_index("link")[["mode", "origin_station_id", "dest_station_id", "line_code"]]
    frames = []
    for f in find_outputs(folder):
        wb = openpyxl.load_workbook(f.path, read_only=True, data_only=True)
        try:
            lf = _read_sheet(wb, "Link_Frequencies", "From NLC")
        finally:
            wb.close()
        qhr = [c for c in lf.columns if QHR_RE.match(c)]
        if len(qhr) != 96 or any(t not in lf.columns for t in TIMEBANDS):
            raise ValueError(f"{f.path.name}: Link_Frequencies needs 6 timebands + 96 QHR columns, got {len(qhr)} QHR")
        lf = lf[lf["Link"].astype(str).str.contains("@")].copy()
        lf["link"] = lf["Link"].astype(str).str.strip()
        lf["line_code"] = lf["link"].str.split("@").str[-1].str.strip().str.upper()
        lf = lf[lf.line_code.isin(LINE_MODE)].copy()
        lf = _numeric(lf, TIMEBANDS + qhr + ["Total"]).copy()
        q = lf[qhr].to_numpy()
        band_err = max(float((lf[b] - q[:, i:j].sum(1)).abs().max()) for b, (i, j) in BAND_QHR.items())
        total_err = float((lf["Total"] - lf[TIMEBANDS].sum(axis=1)).abs().max())
        finding("freq_timeband_vs_qhr", "error" if band_err > 0.5 else "info", f"{f.day_code} max |band - sum(qhr)|", band_err)
        finding("freq_total_vs_bands", "error" if total_err > 0.5 else "info", f"{f.day_code} max |Total - sum(bands)|", total_err)
        day_links = set(lm[lm.day_code == f.day_code].link)
        known = lf.link.isin(link_map.index)
        if (~known).any():
            gone = lf[~known]
            finding("freq_link_not_in_loads", "warning",
                    f"{f.day_code}: {len(gone)} link(s) dropped, {float(gone['Total'].sum()):.0f} trains/day: "
                    + ", ".join(sorted(set(gone.link))[:6]), len(gone))
        lf = lf[known].copy()
        missing = day_links - set(lf.link)
        finding("freq_loads_without_frequency", "warning" if missing else "info",
                f"{f.day_code}: loaded links with no frequency row" + (": " + ", ".join(sorted(missing)[:6]) if missing else ""),
                len(missing))
        lf = lf.join(link_map[["mode", "origin_station_id", "dest_station_id"]], on="link")
        finding("freq_links_in_scope", "info", f"{f.day_code} Link_Frequencies links in scope", len(lf))
        ids = ["mode", "origin_station_id", "dest_station_id", "line_code", "link"]
        per = lf[ids + TIMEBANDS].melt(ids, var_name="slot_code", value_name="trains")
        per["slot_code"] = per.slot_code.map(BAND_TO_PERIOD)
        per["granularity"] = "period"
        qh = lf[ids + qhr].melt(ids, var_name="slot_code", value_name="trains")
        qh["granularity"] = "qhr"
        both = pd.concat([per, qh], ignore_index=True)
        both.insert(0, "day_code", f.day_code)
        frames.append(both)
    out = {"link_freq": pd.concat(frames, ignore_index=True), "dq": pd.DataFrame(dq)}
    for df in out.values():
        df.insert(0, "dataset_id", f"nbt{year % 100:02d}")
    return out
