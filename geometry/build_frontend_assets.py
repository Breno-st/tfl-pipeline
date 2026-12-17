"""Merge the 2020+ edge geometry into the bt-fnt map assets (one asset set for every dataset).

Inputs: the 2019 assets in bt-fnt (features without a `ds` property), geometry/rail_edges_added.geojson
and geometry/station_dots_added.geojson (build_added_edges.py), and the published static export
(which edges / stations each dataset has).

Every feature that does not exist in all datasets gets `ds`: comma-separated dataset ids where it exists
(e.g. "nbt21,nbt22,nbt23,nbt24,nbt25"). Features without `ds` are drawn for every dataset (the 2019
network, incl. interchange links that carry no data). The frontend filters with
['any', ['!', ['has', 'ds']], ['in', <dataset>, ['get', 'ds']]].

2019 edges whose geometry does not reach their stations are replaced by the re-routed paths in
geometry/rail_edges_repaired.geojson (repair_edges.py). The OSM lines layer (tfl_lines.geojson, a 2019
snapshot) gets the year-specific stretches it lacks (Northern line extension, Barking Riverside,
Heathrow T4 loop): one feature per uncovered station pair, with the rail geometry, line name and `ds`.

Coordinates are rounded to 5 decimals (~1 m). Idempotent: features added by a previous run carry
`added: true` and are dropped and rebuilt; `ds` tags on 2019 features are recomputed. Usage (from tfl-fabric/, with .venv):  python geometry/build_frontend_assets.py"""
import gzip
import json
import math
import urllib.request
from pathlib import Path

HERE = Path(__file__).resolve().parent
ASSETS = Path("C:/buildbr/bt-fnt/fntweb/src/assets/data")
BASE_URL = "https://<static-site-host>/tfl/v2"
PRECISION = 5


def get(url):
    r = urllib.request.urlopen(urllib.request.Request(url, headers={"Accept-Encoding": "gzip"}))
    data = r.read()
    return json.loads(gzip.decompress(data) if r.headers.get("Content-Encoding") == "gzip" else data)


def load(name):
    return json.load(open(ASSETS / name, encoding="utf-8"))


def save(name, fc):
    for f in fc["features"]:
        g = f["geometry"]
        if g["type"] == "Point":
            g["coordinates"] = [round(x, PRECISION) for x in g["coordinates"]]
        else:
            g["coordinates"] = [[round(x, PRECISION) for x in p] for p in g["coordinates"]]
    text = json.dumps(fc, separators=(",", ":"), ensure_ascii=False)
    (ASSETS / name).write_text(text, encoding="utf-8")
    return len(text)


def clean_name(name):
    return name.replace("_", " ").replace("  ", " & ")


def main():
    manifest = get(f"{BASE_URL}/manifest.json")
    datasets = [d["id"] for d in sorted(manifest["datasets"], key=lambda d: d["year"])]
    edges, stations = {}, {}
    for ds in datasets:
        base = f"{BASE_URL}/{manifest['version']}/{ds}"
        edges[ds] = {(e["source"], e["target"], e["mode"]) for e in get(f"{base}/backbone/distance-sorted.json")}
        # A station is drawn when listed or when any of its edges exists (Monument from 2020: the
        # Bank & Monument complex lists Bank only, but District/Circle edges use the Monument id).
        stations[ds] = {s["id"] for s in get(f"{base}/stations.json")} | {x for e in edges[ds] for x in e[:2]}

    def ds_of(present):
        return ",".join(d for d in datasets if present(d))

    rail, comm, dots = load("tfl_rail_edges.geojson"), load("tfl_community_edges.geojson"), load("tfl_station_dots.geojson")
    for fc in (rail, comm, dots):                         # 2019 base only (drop features added by a previous run)
        fc["features"] = [f for f in fc["features"] if not f["properties"].pop("added", False)]
        for f in fc["features"]:
            f["properties"].pop("ds", None)

    # Station names as the 2019 assets spell them (the iMap merges dots by name)
    names = {}
    for f in rail["features"]:
        p = f["properties"]
        names.setdefault(p["src"], p["src_name"])
        names.setdefault(p["tgt"], p["tgt_name"])

    def tag(f, present):
        """ds for a 2019 feature that exists in some datasets but not all (none = data-less, always drawn).
        The 2019 assets are the 2019 map: their features always stay drawn for nbt19."""
        if not any(present(d) for d in datasets):
            return 0
        where = [d for d in datasets if d == "nbt19" or present(d)]
        if len(where) < len(datasets):
            f["properties"]["ds"] = ",".join(where)
            return 1
        return 0

    have = {(f["properties"]["src"], f["properties"]["tgt"], f["properties"]["mode"]) for f in rail["features"]}
    tagged = sum(tag(f, lambda d, p=f["properties"]: (p["src"], p["tgt"], p["mode"]) in edges[d])
                 for f in rail["features"])
    tagged_c = sum(tag(f, lambda d, p=f["properties"]: (p["src"], p["tgt"], p["mode"]) in edges[d]
                       or (p["tgt"], p["src"], p["mode"]) in edges[d]) for f in comm["features"])
    tagged_s = sum(tag(f, lambda d, p=f["properties"]: p["naptanid"] in stations[d]) for f in dots["features"])
    print(f"2019 features tagged: rail {tagged}, community {tagged_c}, dots {tagged_s}")

    # 2019 edges re-routed by repair_edges.py (geometry stopped short of a station)
    repaired_path = HERE / "rail_edges_repaired.geojson"
    repairs = {(r["src"], r["tgt"], r["mode"]): r["coordinates"]
               for r in (json.load(open(repaired_path, encoding="utf-8")) if repaired_path.exists() else [])}
    n_rep = 0
    for f in rail["features"]:
        p = f["properties"]
        c = repairs.get((p["src"], p["tgt"], p["mode"]))
        if c:
            f["geometry"]["coordinates"] = c
            n_rep += 1
    print(f"2019 edges re-routed: {n_rep} of {len(repairs)} repairs")
    for fc in (rail, comm, dots):
        for f in fc["features"]:
            if "ds" in f["properties"]:
                q = f["properties"]
                print(f"  2019 {q.get('mode')}: {q.get('src_name', q.get('name'))} -> {q.get('tgt_name', '')}: {q['ds']}")

    added = json.load(open(HERE / "rail_edges_added.geojson", encoding="utf-8"))["features"]
    new_rail = []
    for f in added:
        p = f["properties"]
        key = (p["src"], p["tgt"], p["mode"])
        if key in have:
            continue
        sn = names.get(p["src"], clean_name(p["src_name"]))
        tn = names.get(p["tgt"], clean_name(p["tgt_name"]))
        new_rail.append({"type": "Feature", "geometry": f["geometry"], "properties": {
            "src": p["src"], "tgt": p["tgt"], "src_name": sn, "tgt_name": tn, "distance": p["distance"],
            "traffic": 0.0, "mode": p["mode"], "direction": p["direction"], "distance_km": p["distance_km"],
            "ds": ds_of(lambda d, k=key: k in edges[d]), "added": True}})
    rail["features"] += new_rail

    # iMap: one undirected feature per station pair (geometry of the first direction), weight = 1/D
    pairs = {(frozenset((f["properties"]["src"], f["properties"]["tgt"])), f["properties"]["mode"])
             for f in comm["features"]}
    new_comm = []
    for f in new_rail:
        p = f["properties"]
        pair = (frozenset((p["src"], p["tgt"])), p["mode"])
        if pair in pairs:
            continue
        pairs.add(pair)
        present = lambda d, s=p["src"], t=p["tgt"], m=p["mode"]: (s, t, m) in edges[d] or (t, s, m) in edges[d]
        new_comm.append({"type": "Feature", "geometry": f["geometry"], "properties": {
            "src": p["src"], "tgt": p["tgt"], "src_name": p["src_name"], "tgt_name": p["tgt_name"],
            "weight": round(1 / p["distance_km"], 6), "distance_km": round(p["distance_km"], 4),
            "mode": p["mode"], "ds": ds_of(present), "added": True}})
    comm["features"] += new_comm

    have_dots = {f["properties"]["naptanid"] for f in dots["features"]}
    new_dots = []
    for f in json.load(open(HERE / "station_dots_added.geojson", encoding="utf-8"))["features"]:
        p = f["properties"]
        if p["naptanid"] in have_dots:
            continue
        new_dots.append({"type": "Feature", "geometry": f["geometry"], "properties": {
            "naptanid": p["naptanid"], "name": names.get(p["naptanid"], clean_name(p["name"])), "line": p["line"],
            "colour": p["colour"], "mode": p["mode"],
            "ds": ds_of(lambda d, s=p["naptanid"]: s in stations[d]), "added": True}})
    dots["features"] += new_dots

    lines, new_lines = lines_layer(rail)

    for name, fc, n in (("tfl_rail_edges.geojson", rail, new_rail), ("tfl_community_edges.geojson", comm, new_comm),
                        ("tfl_station_dots.geojson", dots, new_dots), ("tfl_lines.geojson", lines, new_lines)):
        size = save(name, fc)
        print(f"{name}: {len(fc['features'])} features (+{len(n)} with ds), {size / 1e6:.2f} MB")
    for f in new_rail:
        p = f["properties"]
        print(f"  {p['mode']:10s} {p['src_name']} -> {p['tgt_name']}: {p['ds']}")
    for f in new_dots:
        print(f"  dot {f['properties']['name']}: {f['properties']['ds']}")
    for f in new_lines:
        q = f["properties"]
        print(f"  line {q['line']}: {q['src_name']} - {q['tgt_name']}: {q['ds']}")

    # Every edge / station of every dataset now has geometry
    rail_keys = {(f["properties"]["src"], f["properties"]["tgt"], f["properties"]["mode"]) for f in rail["features"]}
    dot_keys = {f["properties"]["naptanid"] for f in dots["features"]}
    for d in datasets:
        miss_e = edges[d] - rail_keys
        miss_s = stations[d] - dot_keys
        print(f"{d}: edges without geometry {len(miss_e)}, stations without dot {len(miss_s)}"
              + (f" {sorted(miss_e)[:4]}" if miss_e else ""))


def metres(a, b):
    return math.hypot((a[0] - b[0]) * 111320 * math.cos(math.radians(51.5)), (a[1] - b[1]) * 111320)


def lines_layer(rail):
    """tfl_lines.geojson + the year-specific rail stretches it does not draw (2019 snapshot), with `ds`."""
    lines = load("tfl_lines.geojson")
    lines["features"] = [f for f in lines["features"] if not f["properties"].pop("added", False)]
    pts = []                                              # (line, point) of the base lines layer
    for f in lines["features"]:
        g = f["geometry"]
        parts = [g["coordinates"]] if g["type"] == "LineString" else g["coordinates"]
        pts += [(f["properties"]["line"], c) for part in parts for c in part]
    colour = {f["properties"]["line"]: f["properties"]["colour"] for f in lines["features"]}

    def lines_near(pt, r=150):
        return {ln for ln, c in pts if abs(c[1] - pt[1]) < 0.003 and metres(c, pt) < r}

    todo, seen = [], set()                                # one feature per station pair (fwd geometry)
    for f in rail["features"]:
        p = f["properties"]
        pair = (frozenset((p["src"], p["tgt"])), p["mode"])
        # the lines layer is the 2019 network: only stretches absent in 2019 can be missing from it
        if not p.get("ds") or "nbt19" in p["ds"].split(",") or p["direction"] != "fwd" or pair in seen:
            continue
        seen.add(pair)
        c = f["geometry"]["coordinates"]
        # drawn already when most of its vertices lie near the lines layer (a midpoint test misses
        # stretches that start along an existing line, e.g. Kennington – Nine Elms)
        if sum(1 for x in c if lines_near(x, 100)) < 0.7 * len(c):
            todo.append(f)
    line_of = {}
    for _ in range(3):                                    # tube: the line at one end, else of a connected stretch
        for f in todo:
            p, c = f["properties"], f["geometry"]["coordinates"]
            if id(f) in line_of:
                continue
            if p["mode"] in ("overground", "dlr"):
                line_of[id(f)] = "Overground" if p["mode"] == "overground" else "DLR"
                continue
            near = (lines_near(c[0]) | lines_near(c[-1])) & set(colour)
            if len(near) == 1:
                line_of[id(f)] = near.pop()
                continue
            for g in todo:
                q = g["properties"]
                if id(g) in line_of and {q["src"], q["tgt"]} & {p["src"], p["tgt"]}:
                    line_of[id(f)] = line_of[id(g)]
                    break
    new = []
    for f in todo:
        p = f["properties"]
        ln = line_of.get(id(f))
        if not ln:
            print(f"  WARNING no line name for {p['src_name']} - {p['tgt_name']}: not added to the lines layer")
            continue
        new.append({"type": "Feature", "geometry": {"type": "LineString", "coordinates": f["geometry"]["coordinates"]},
                    "properties": {"line": ln, "colour": colour.get(ln, "#888888"), "src_name": p["src_name"],
                                   "tgt_name": p["tgt_name"], "ds": p["ds"], "added": True}})
    lines["features"] += new
    return lines, new


if __name__ == "__main__":
    main()
