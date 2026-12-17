"""Per-day community partitions (additive product, NOT part of export.requests() / path() / compute(); communities/<mode>-<kpi>-louvain.json, the frozen 2019 export and the 754-response parity are untouched).

WHY: the Passenger Demand and Service Provision community maps publish ONE partition per mode (the year aggregate: every day type and period summed), so the map cannot show a day type. This product adds the
partition of every DAY TYPE (all periods of the day summed; NOT periods) for Demand (kpi `traffic`, passengers) and Service (kpi `service`, trains), and it is the SAME partition as the `day[d]` cell of
community-similarity.json (export.community_similarity): same rows (v.flow / v.trains of the mode and day, columns origin_station_id, dest_station_id, value), same graph (gold._build_graph on the
connection sums > 0), same Louvain (gold._louvain: seed 42, resolution 1). The map and the NMI day cells therefore agree. (export._sim_partition additionally runs 5 stability seeds, which a map file does not
need; `partition()` here repeats its graph and Louvain steps exactly and the tests assert identical groupings against _sim_partition.)

Files, per dataset: communities/<mode>-<kpi>-louvain-<day>.json, mode in tube | overground | dlr, kpi in traffic | service (service only for datasets with trains), day = the dataset's own lower-case day
code (mtt / fri / sat / sun for nbt19-21; mon / twt / fri / sat / sun for nbt22-25). A day with no flow (traffic) or no trains (service) for a mode has NO file. The names cannot collide with the aggregate
files communities/<mode>-<kpi>-<method>.json (methods louvain / spectral): the day code is a third part after `-louvain-`.
Rows: exactly the shape and field order of export.communities(): naptanid, name, lat, lng, community_id, community_color, community_size, modularity; sorted by (community_id, naptanid); name / lat / lng from
Dim_Station (the station view communities() joins), community_size = stations of the community in this file, modularity = modularity of the day partition on its graph (weights = the layer's raw weights),
rounded to 6 decimals (the 4-decimal figure of the NMI cell is the same value rounded further). Stations are the stations of the partition (those with at least one connection of the day).
Labels: aligned to the reference zoning with community_align.relabel(part, REFERENCE[mode]) exactly as the aggregate files are (a zone keeps its id and colour across days, years and layers); a mode without a
reference keeps the raw Louvain numbering. Colour = COMMUNITY_COLORS[id % 16] (community_align.align). Relabelling is a bijection on communities: every NMI is unchanged.
Bytes are deterministic (dumps()). Announcement: the boolean `community_days: true` of <dataset>/meta.json / manifest.json (scripts/merge_additive_flags.py --enable community_days, run AFTER export_static).
"""
from __future__ import annotations

import json

import pandas as pd

import community_align
import export
import gold
from community_reference import REFERENCE

PRODUCT = "community-days"
SCHEMA = "tfl.community-days/1"
MODES = list(export.MODES)
KPIS = ["traffic", "service"]
DAY_CODES = ["mon", "twt", "mtt", "fri", "sat", "sun"]          # every day code a dataset can have (nbt19-21: mtt/fri/sat/sun; nbt22-25: mon/twt/fri/sat/sun)
COLUMNS = ["naptanid", "name", "lat", "lng", "community_id", "community_color", "community_size", "modularity"]
GLOB = "communities/*-louvain-*.json"                            # authorisation pattern (names are then checked strictly by NAME_RE)
NAME_RE = r"^communities/(tube|overground|dlr)-(traffic|service)-louvain-(mon|twt|mtt|fri|sat|sun)\.json$"


def file_name(mode: str, kpi: str, day: str) -> str:
    """Path relative to the dataset folder."""
    return f"communities/{mode}-{kpi}-louvain-{day}.json"


def expected_names(days: list[str], has_service: bool) -> list[str]:
    """Every file name the product can contain for a dataset (a mode / day without data has no file): the file list the merge and the tests check against."""
    return [file_name(m, k, d) for m in MODES for k in (KPIS if has_service else KPIS[:1]) for d in days]


def partition(rows: pd.DataFrame):
    """(parts, labels, modularity) of one layer and one day, or None. rows: origin_station_id, dest_station_id, value (the ORIGINAL weight, any number of rows per connection). The same
    steps as export._sim_partition (connection sums > 0, gold._build_graph, gold._louvain seed 42); labels = {station: raw community index}; modularity unrounded."""
    import networkx.algorithms.community as nxc
    base = rows.groupby(["origin_station_id", "dest_station_id"], as_index=False)["value"].sum()
    base = base[base["value"] > 0]
    if base.empty:
        return None
    G = gold._build_graph(base)
    if G is None or G.number_of_nodes() < 2:
        return None
    parts = gold._louvain(G)
    labels = {s: i for i, nodes in enumerate(parts) for s in nodes}
    return labels, float(nxc.quality.modularity(G, parts, weight="weight"))


def aligned_ids(labels: dict, mode: str) -> dict:
    """{station: community id}: the labels relabelled to the reference zoning of the mode (community_align.relabel), or the raw ids when the mode has no reference."""
    ref = REFERENCE.get(mode)
    if not ref:
        return dict(labels)
    mp = community_align.relabel(pd.Series(labels), ref)
    return {s: int(mp[c]) for s, c in labels.items()}


def station_view(v) -> dict:
    """{station_id: (name, lat, lng)} from Dim_Station, with the null handling of export.communities()."""
    st = v.tables["Dim_Station"][["station_id", "name", "lat", "lon"]]
    return {r.station_id: (r.name, float(export._v(r.lat) or 0), float(export._v(r.lon) or 0)) for r in st.itertuples()}


def rows_of(ids: dict, modularity: float, stations: dict) -> list[dict]:
    """The file rows (the shape and field order of export.communities()), sorted by (community_id, naptanid)."""
    size = pd.Series(list(ids.values())).value_counts().to_dict()
    mod = round(float(modularity), 6)
    out = []
    for s in sorted(ids, key=lambda s: (ids[s], s)):
        name, lat, lng = stations.get(s, (s, 0.0, 0.0))
        out.append({"naptanid": s, "name": export._v(name) or s, "lat": lat, "lng": lng, "community_id": int(ids[s]),
                    "community_color": community_align.COMMUNITY_COLORS[int(ids[s]) % len(community_align.COMMUNITY_COLORS)],
                    "community_size": int(size[ids[s]]), "modularity": mod})
    return out


def build(v, days: list[str]) -> dict:
    """{file name relative to the dataset folder: rows} for one dataset from its Views `v` (v.flow, v.trains, v.tables['Dim_Station']); {} without flows. Same inputs as
    export.community_similarity: the flows / trains of the mode and day (all periods), every connection summed."""
    if v.flow is None:
        return {}
    stations = station_view(v)
    cols = ["origin_station_id", "dest_station_id", "value"]
    out: dict = {}
    for mode in MODES:
        layers = [("traffic", v.flow[v.flow["mode"] == mode].rename(columns={"passengers": "value"}))]
        if v.trains is not None:
            layers.append(("service", v.trains[v.trains["mode"] == mode].rename(columns={"trains": "value"})))
        for kpi, frame in layers:
            for d in days:
                fd = frame[frame.day == d]
                if fd.empty:
                    continue
                p = partition(fd[cols])
                if p is None:
                    continue
                labels, mod = p
                out[file_name(mode, kpi, d)] = rows_of(aligned_ids(labels, mode), mod, stations)
    return out


def dumps(rows: list) -> str:
    return json.dumps(rows, separators=(",", ":"), ensure_ascii=False, allow_nan=False) + "\n"


def release_entry() -> bool:
    """Additive manifest entry: the boolean `true` (the convention of period_distribution / similarity_robust)."""
    return True
