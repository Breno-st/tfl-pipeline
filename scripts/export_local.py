"""Run the static export (pipeline/export.py) locally on a snapshot of one dataset's warehouse tables
(export_static.Notebook mode=snapshot → scripts/lake_download.py export_src/<ds> <dir>).

  python scripts/export_local.py <snapshot dir> --out <dir>          write the files
  python scripts/export_local.py <snapshot dir> --parity <baseline>  compare with the golden baseline
                                                                    (bt-bck/regression/baseline_2019)
Parity: every baseline response is mapped to its static file and compared after canonicalisation
(floats to 10 significant digits; row order ignored, the legacy SQL had no ORDER BY)."""
import argparse
import gzip
import json
import sys
import time
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipeline"))
import export  # noqa: E402

LEGACY_DAY = {"weekday": "mtt", "friday": "fri", "saturday": "sat", "sunday": "sun"}
DROP = {"station-activity": ["granularity"], "qhr-timeseries": ["kpi"], "community-nmi": ["kpi"],
        "communities": ["day", "period"], "community-dendrogram": ["day", "period"]}


def load(snapshot: Path, legacy_parity: bool = False):
    """legacy_parity=True (frozen nbt19 only, used by --parity): the explicit LEGACY COMPATIBILITY view that reproduces the golden
    baseline (legacy API rounding, no comet fields, the preserved pre-2026-11-09 community rows). Never used for --out."""
    t = {f.stem: pd.read_parquet(f) for f in snapshot.glob("*.parquet")}
    ds = t["Fact_EdgeRanking"].dataset_id.iloc[0]
    info = t["Dim_Dataset"].set_index("dataset_id").loc[ds]
    days = (t["Bridge_DatasetDay"][t["Bridge_DatasetDay"].dataset_id == ds].merge(t["Dim_DayType"])
            .sort_values("day_order").day_code.str.lower().tolist())
    return ds, info, days, export.Views(t, frozen=bool(info.is_frozen), legacy_parity=legacy_parity)      # frozen nbt19: legacy baseline endpoints (parity)


def to_request(endpoint, params):
    p = {k: v for k, v in params.items() if k not in DROP.get(endpoint, [])}
    if "date" in p:
        p["day"] = LEGACY_DAY[p.pop("date").split("-", 1)[1]]
    if endpoint == "backbone":
        p.pop("granularity", None)
        if p["kpi"] == "distance":
            p = {"kpi": "distance", "method": p["method"]}
    return endpoint, p


def canon(x):
    if isinstance(x, float):
        return float(f"{x:.10g}")
    if isinstance(x, dict):
        return {k: canon(v) for k, v in x.items()}
    if isinstance(x, list):
        items = [canon(i) for i in x]
        if items and all(isinstance(i, dict) for i in items):
            return sorted(items, key=lambda i: json.dumps(i, sort_keys=True))
        return items
    return x


def diff(a, b):
    """Short description of the difference between two canonical values."""
    if isinstance(a, list) and isinstance(b, list):
        if a and isinstance(a[0], list):
            m = max((abs(x - y) for ra, rb in zip(a, b) for x, y in zip(ra, rb)), default=0)
            return f"matrix {len(a)}x{len(a[0]) if a else 0} vs {len(b)}, max |d|={m:.4g}"
        sa, sb = {json.dumps(i, sort_keys=True) for i in a}, {json.dumps(i, sort_keys=True) for i in b}
        ex = sorted(sa - sb)[:1] + sorted(sb - sa)[:1]
        return f"rows {len(a)} vs {len(b)}, only-new {len(sa - sb)}, only-legacy {len(sb - sa)}; e.g. {ex}"
    if isinstance(a, dict) and isinstance(b, dict):
        return "; ".join(f"{k}: {diff(a.get(k), b.get(k))}" for k in sorted(set(a) | set(b)) if a.get(k) != b.get(k))
    return f"{str(a)[:200]} vs {str(b)[:200]}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("snapshot", type=Path)
    ap.add_argument("--out", type=Path)
    ap.add_argument("--parity", type=Path)
    ap.add_argument("--only", help="endpoint filter for --parity")
    a = ap.parse_args()
    ds, info, days, v = load(a.snapshot)
    year, frozen = int(info.year), bool(info.is_frozen)
    if a.out:
        t0, done = time.perf_counter(), set()
        for endpoint, p in export.requests(days, bool(info.has_operations), has_service=v.has_service, has_flow=v.flow is not None,
                                           retired_disparity=v.disp_retired):
            rel = export.path(endpoint, p)
            if rel in done:
                continue
            f = a.out / ds / rel
            f.parent.mkdir(parents=True, exist_ok=True)
            f.write_text(json.dumps(export.compute(v, endpoint, p, year, days, frozen), separators=(",", ":"),
                                    allow_nan=False), encoding="utf-8")
            done.add(rel)
        print(f"{ds}: {len(done)} files in {time.perf_counter() - t0:.0f}s -> {a.out / ds}")
    if a.parity:
        ds, info, days, v = load(a.snapshot, legacy_parity=True)      # explicit legacy compatibility view (see load)
        index = json.loads((a.parity / "index.json").read_text())
        planned = {export.path(e, p) for e, p in export.requests(days, bool(info.has_operations), has_service=v.has_service, has_flow=v.flow is not None,
                                                                  retired_disparity=v.disp_retired)}
        ok, bad, by_ep = 0, [], {}
        for rel, entry in index.items():
            if a.only and entry["endpoint"] != a.only:
                continue
            endpoint, p = to_request(entry["endpoint"], entry["params"])
            target = export.path(endpoint, p)
            assert target in planned, f"baseline request not in export plan: {rel} -> {target}"
            legacy = canon(json.loads(gzip.open(a.parity / rel).read()))
            new = canon(json.loads(json.dumps(export.compute(v, endpoint, p, year, days, frozen))))
            st = by_ep.setdefault(entry["endpoint"], [0, 0])
            if new == legacy:
                ok += 1
                st[0] += 1
            else:
                bad.append((rel, diff(new, legacy)))
                st[1] += 1
        for ep, (g, b) in sorted(by_ep.items()):
            print(f"  {ep:26s} identical {g:4d}  different {b:4d}")
        for rel, d in bad[:25]:
            print(f"DIFF {rel}: {d[:600]}")
        print(f"parity {ds}: {ok} identical, {len(bad)} different")


if __name__ == "__main__":
    main()
