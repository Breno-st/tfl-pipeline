"""Re-route 2019 map edges whose geometry does not reach their stations (found by the endpoint audit:
an edge end far from where the station's other edges meet), along current OpenStreetMap rail ways.

Each repair is a station pair; both directions get the routed path (the reverse one reversed). Each end
is the point where the station's other edges of that mode already meet (their mean end point), so the
repaired edge joins them; a station without other edges uses its published stations.json coordinate. Output: geometry/rail_edges_repaired.geojson
({src, tgt, mode} → coordinates), applied to tfl_rail_edges.geojson by build_frontend_assets.py.

Usage (from tfl-fabric/, with .venv):  python geometry/repair_edges.py"""
import json
import time
from pathlib import Path

from build_added_edges import BASE_URL, curl, route, short, track_graph

HERE = Path(__file__).resolve().parent
ASSETS = Path("C:/buildbr/bt-fnt/fntweb/src/assets/data")

# (mode, station, station): edges whose drawn geometry stops short of a station or starts at the wrong one.
REPAIRS = [
    ("tube", "940GZZLUKOY", "940GZZLUECT"),         # Kensington Olympia – Earl's Court: stub reaching neither station
    ("tube", "940GZZLUCHX", "940GZZLULSQ"),         # Charing Cross – Leicester Square: starts ~190 m from Charing Cross
    ("tube", "940GZZLUHR5", "940GZZLUHRC"),         # Heathrow T5 – T2&3: stub (275 m / 520 m short)
    ("tube", "940GZZLUHGR", "940GZZLUNAN"),         # Hanger Lane – North Acton: stops 480 m west of North Acton
    ("tube", "940GZZLUWTA", "940GZZLUNAN"),         # West Acton – North Acton: same
    ("overground", "910GLIVST", "910GBTHNLGR"),     # Liverpool Street – Bethnal Green: ends at the Underground station
    ("overground", "910GBTHNLGR", "910GCAMHTH"),    # Bethnal Green – Cambridge Heath: same
]


def main():
    manifest = json.loads(curl(f"{BASE_URL}/manifest.json"))
    pts = {}
    for d in manifest["datasets"]:
        for s in json.loads(curl(f"{BASE_URL}/{manifest['version']}/{d['id']}/stations.json")):
            pts.setdefault(s["id"], ((s["lng"], s["lat"]), short(s["name"])))
    feats = json.load(open(ASSETS / "tfl_rail_edges.geojson", encoding="utf-8"))["features"]
    edges = {(f["properties"]["src"], f["properties"]["tgt"], f["properties"]["mode"]) for f in feats}
    broken = {(m, x, y) for m, a, b in REPAIRS for x, y in ((a, b), (b, a))}

    def meeting_point(sid, mode):
        """Mean end point of the station's other (not repaired) edges of this mode, else the station point."""
        ends = []
        for f in feats:
            p, c = f["properties"], f["geometry"]["coordinates"]
            if p["mode"] != mode or (mode, p["src"], p["tgt"]) in broken:
                continue
            if p["src"] == sid:
                ends.append(c[0])
            if p["tgt"] == sid:
                ends.append(c[-1])
        if not ends:
            return pts[sid][0]
        return (sum(e[0] for e in ends) / len(ends), sum(e[1] for e in ends) / len(ends))
    out = []
    for mode, a, b in REPAIRS:
        missing = [x for x in (a, b) if x not in pts]
        if missing:
            raise SystemExit(f"unknown station id(s) {missing}: check the REPAIRS list")
        na, nb = pts[a][1], pts[b][1]
        pa, pb = meeting_point(a, mode), meeting_point(b, mode)
        coords, note = route(*track_graph(pa, pb), pa, pb)
        if coords is None:
            raise SystemExit(f"{mode} {na} – {nb}: no track route ({note}); not repaired")
        print(f"  {mode:10s} {na} – {nb}: {note}")
        for s, t, c in ((a, b, coords), (b, a, coords[::-1])):
            if (s, t, mode) in edges:
                out.append({"src": s, "tgt": t, "mode": mode, "coordinates": [[round(x, 6), round(y, 6)] for x, y in c]})
        time.sleep(2)                                   # be polite to the public Overpass server
    (HERE / "rail_edges_repaired.geojson").write_text(json.dumps(out, separators=(",", ":")), encoding="utf-8")
    print(f"wrote {len(out)} repaired directed edges")


if __name__ == "__main__":
    main()
