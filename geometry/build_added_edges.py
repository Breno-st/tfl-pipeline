"""Track geometry for the directed edges that exist from 2020 on but not in the 2019 map
(bt-fnt assets tfl_rail_edges.geojson), routed along current OpenStreetMap rail ways.

For each new edge: fetch railway ways (subway / rail / light_rail) around both stations from the
Overpass API, build the track graph, take the shortest path between the track nodes nearest to the
two stations, and prepend/append the station positions. Sanity limits (snap distance, detour ratio)
fall back to a straight segment and flag it. Edges come from the published static export (every
dataset's distance backbone lists all its edges with station coordinates).

Output (same properties as tfl_rail_edges.geojson / tfl_station_dots.geojson, plus first/last dataset):
  geometry/rail_edges_added.geojson, geometry/station_dots_added.geojson, geometry/added_edges.png
Usage (from tfl-fabric/, with .venv):  python geometry/build_added_edges.py"""
import json
import math
import subprocess
import time
import urllib.parse
from pathlib import Path

import networkx as nx

HERE = Path(__file__).resolve().parent
ASSETS = Path("C:/buildbr/bt-fnt/fntweb/src/assets/data")
BASE_URL = "https://<static-site-host>/tfl/v2"
OVERPASS = ["https://overpass-api.de/api/interpreter", "https://overpass.kumi.systems/api/interpreter",
            "https://overpass.private.coffee/api/interpreter"]   # public mirrors, tried in turn
MAX_SNAP_KM = 0.4          # station → nearest track node
MAX_DETOUR = 3.2           # path length / geodesic (Heathrow T4 loop is ~2.5)
SNAP_PENALTY = 25          # cost of 1 km station → track hop vs 1 km of track (avoid corner cutting)
SUFFIXES = (" Underground Station", " Rail Station", " DLR Station", " LU")


def curl(url, data=None):
    cmd = ["curl", "-s", "--fail", "--compressed", "-A", "TfL-map-builder/1.0 (research)", url]
    if data is not None:
        cmd += ["--data-urlencode", f"data={data}"]
    return subprocess.run(cmd, capture_output=True, check=True).stdout


def overpass(query, rounds=5):
    """Query the public Overpass mirrors with exponential backoff (they are often at capacity)."""
    wait = 5
    for r in range(rounds):
        for url in OVERPASS:
            try:
                return json.loads(curl(url, query))
            except (subprocess.CalledProcessError, json.JSONDecodeError):
                continue
        print(f"    overpass busy, retry in {wait}s")
        time.sleep(wait)
        wait *= 2
    raise RuntimeError("Overpass mirrors unavailable")


def km(a, b):
    """Haversine km between (lon, lat) points."""
    lon1, lat1, lon2, lat2 = map(math.radians, (*a, *b))
    h = math.sin((lat2 - lat1) / 2) ** 2 + math.cos(lat1) * math.cos(lat2) * math.sin((lon2 - lon1) / 2) ** 2
    return 2 * 6371.0 * math.asin(math.sqrt(h))


def short(name):
    for s in SUFFIXES:
        if name.endswith(s):
            return name[: -len(s)]
    return name


def new_edges():
    """{(src, tgt, mode): info} for edges of any 2020+ dataset missing from the 2019 map."""
    have = {(f["properties"]["src"], f["properties"]["tgt"], f["properties"]["mode"])
            for f in json.load(open(ASSETS / "tfl_rail_edges.geojson", encoding="utf-8"))["features"]}
    manifest = json.loads(curl(f"{BASE_URL}/manifest.json"))
    names = {}
    out = {}
    for ds in [d["id"] for d in manifest["datasets"] if not d["frozen"]]:
        base = f"{BASE_URL}/{manifest['version']}/{ds}"
        names.update({s["id"]: s["name"] for s in json.loads(curl(f"{base}/stations.json"))})
        for e in json.loads(curl(f"{base}/backbone/distance-sorted.json")):
            k = (e["source"], e["target"], e["mode"])
            if k in have:
                continue
            info = out.setdefault(k, {"src_pt": (e["sourceLng"], e["sourceLat"]), "tgt_pt": (e["targetLng"], e["targetLat"]),
                                      "km": e["kpiValue"], "first": ds, "last": ds})
            info["last"] = ds
    return out, names


def track_graph(a, b, scale=1.0):
    pad = (0.012 + 0.25 * max(abs(a[0] - b[0]), abs(a[1] - b[1]))) * scale
    s, w = min(a[1], b[1]) - pad, min(a[0], b[0]) - pad
    n, e = max(a[1], b[1]) + pad, max(a[0], b[0]) + pad
    q = (f'[out:json][timeout:90];way["railway"~"^(subway|rail|light_rail)$"]({s},{w},{n},{e});'
         "(._;>;);out body;")
    data = overpass(q)
    pts = {el["id"]: (el["lon"], el["lat"]) for el in data["elements"] if el["type"] == "node"}
    G = nx.Graph()
    for el in data["elements"]:
        if el["type"] == "way":
            nd = el["nodes"]
            for u, v in zip(nd, nd[1:]):
                if u in pts and v in pts:
                    G.add_edge(u, v, w=km(pts[u], pts[v]))
    return G, pts


def route(G, pts, a, b):
    """Shortest track path a → b; None when the sanity limits fail. Each station connects to every track
    node within MAX_SNAP_KM (weighted by that distance × SNAP_PENALTY), so a nearer but unconnected track (another line
    at an interchange) or a snap point past a junction does not decide the route."""
    if not G.number_of_nodes():
        return None, "no track"
    near = {}
    for end, p in (("A", a), ("B", b)):
        near[end] = {x: d for x in G.nodes if (d := km(pts[x], p)) <= MAX_SNAP_KM}
        if not near[end]:
            return None, f"snap {min(km(pts[x], p) for x in G.nodes):.2f} km"
    H = G.copy()
    H.add_weighted_edges_from([("A", x, d * SNAP_PENALTY) for x, d in near["A"].items()] +
                              [(x, "B", d * SNAP_PENALTY) for x, d in near["B"].items()], weight="w")
    try:
        path = nx.shortest_path(H, "A", "B", weight="w")[1:-1]
    except nx.NetworkXNoPath:
        return None, "no path"
    snap = max(near["A"][path[0]], near["B"][path[-1]])
    coords = [a] + [pts[x] for x in path] + [b]
    length = sum(km(p, q) for p, q in zip(coords, coords[1:]))
    if length > MAX_DETOUR * km(a, b) + 0.3:
        return None, f"detour {length / km(a, b):.2f}"
    return coords, f"ok {length:.2f} km, snap {snap * 1000:.0f} m"


def direction(coords):
    (x0, y0), (x1, y1) = coords[0], coords[-1]
    dlat, dlon = y1 - y0, (x1 - x0) * math.cos(math.radians((y0 + y1) / 2))
    return "fwd" if (dlat > 0 if abs(dlat) >= abs(dlon) else dlon > 0) else "rev"


def main():
    edges, names = new_edges()
    print(f"{len(edges)} new directed edges")
    cache, features = {}, []
    for (src, tgt, mode), info in sorted(edges.items()):
        pair = tuple(sorted((src, tgt)))
        if pair not in cache:
            cache[pair] = track_graph(info["src_pt"], info["tgt_pt"])
            time.sleep(2)                                # be polite to the public Overpass server
        coords, note = route(*cache[pair], info["src_pt"], info["tgt_pt"])
        if coords is None and note in ("no path", "no track") or note.startswith("snap"):
            cache[pair] = track_graph(info["src_pt"], info["tgt_pt"], scale=3)    # wider area, once
            coords, note = route(*cache[pair], info["src_pt"], info["tgt_pt"])
        straight = coords is None
        coords = coords or [info["src_pt"], info["tgt_pt"]]
        print(f"  {mode:10s} {short(names.get(src, src))} -> {short(names.get(tgt, tgt))}: "
              f"{'STRAIGHT (' + note + ')' if straight else note}")
        features.append({"type": "Feature", "geometry": {"type": "LineString",
                                                         "coordinates": [[round(x, 6), round(y, 6)] for x, y in coords]},
                         "properties": {"src": src, "tgt": tgt, "src_name": short(names.get(src, src)),
                                        "tgt_name": short(names.get(tgt, tgt)), "distance": round(info["km"], 3),
                                        "traffic": 0.0, "mode": mode, "direction": direction(coords),
                                        "distance_km": round(info["km"], 6), "first_dataset": info["first"],
                                        "last_dataset": info["last"], "straight": straight}})
    (HERE / "rail_edges_added.geojson").write_text(
        json.dumps({"type": "FeatureCollection", "features": features}, separators=(",", ":")), encoding="utf-8")

    dots = {f["properties"]["naptanid"] for f in
            json.load(open(ASSETS / "tfl_station_dots.geojson", encoding="utf-8"))["features"]}
    stations = {}
    for f in features:
        p, c = f["properties"], f["geometry"]["coordinates"]
        for sid, pt in ((p["src"], c[0]), (p["tgt"], c[-1])):
            if sid not in dots:
                stations[sid] = {"type": "Feature", "geometry": {"type": "Point", "coordinates": pt},
                                 "properties": {"naptanid": sid, "name": short(names.get(sid, sid)),
                                                "line": p["mode"].capitalize(), "colour": "#888888", "mode": p["mode"]}}
    (HERE / "station_dots_added.geojson").write_text(
        json.dumps({"type": "FeatureCollection", "features": list(stations.values())}, indent=1), encoding="utf-8")
    print(f"wrote {len(features)} edges, {len(stations)} new station dots: "
          f"{[s['properties']['name'] for s in stations.values()]}")
    plot(features)


def plot(features):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    old = json.load(open(ASSETS / "tfl_rail_edges.geojson", encoding="utf-8"))["features"]
    pairs = {}
    for f in features:
        pairs.setdefault(tuple(sorted((f["properties"]["src"], f["properties"]["tgt"]))), f)
    n = len(pairs)
    cols = 4
    fig, axes = plt.subplots(math.ceil(n / cols), cols, figsize=(4 * cols, 4 * math.ceil(n / cols)))
    for ax, f in zip(axes.flat, pairs.values()):
        xs, ys = zip(*f["geometry"]["coordinates"])
        cx, cy, r = (min(xs) + max(xs)) / 2, (min(ys) + max(ys)) / 2, max(max(xs) - min(xs), max(ys) - min(ys)) * 0.8 + 0.006
        for o in old:
            ox, oy = zip(*o["geometry"]["coordinates"])
            if min(ox) < cx + r and max(ox) > cx - r and min(oy) < cy + r and max(oy) > cy - r:
                ax.plot(ox, oy, color="#bbbbbb", lw=1)
        ax.plot(xs, ys, color="red" if not f["properties"]["straight"] else "orange", lw=2)
        ax.plot([xs[0], xs[-1]], [ys[0], ys[-1]], "ko", ms=4)
        ax.set_xlim(cx - r, cx + r)
        ax.set_ylim(cy - r * 0.65, cy + r * 0.65)
        p = f["properties"]
        ax.set_title(f"{p['src_name']} – {p['tgt_name']}", fontsize=9)
        ax.set_xticks([])
        ax.set_yticks([])
    for ax in list(axes.flat)[n:]:
        ax.axis("off")
    fig.tight_layout()
    fig.savefig(HERE / "added_edges.png", dpi=80)


if __name__ == "__main__":
    main()
