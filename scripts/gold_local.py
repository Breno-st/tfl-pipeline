"""Run the gold layer (pipeline/gold.py) locally for one NUMBAT year, straight from the workbooks
(same frames the warehouse holds after Phase 3). Prints row counts, timings and samples.
Usage (from tfl-fabric/, with .venv):  python scripts/gold_local.py 2020 [--out <dir for parquet>]"""
import os
import argparse
import sys
import time
from pathlib import Path

import pandas as pd

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipeline"))
import gold    # noqa: E402
import numbat  # noqa: E402

SRC = Path(os.environ.get("NUMBAT_SRC", "<path-to-numbat-workbooks>"))
MODE_ID = {"dlr": 1, "overground": 2, "tube": 3}
PERIOD_ID = {"Morning": 1, "AM Peak": 2, "Midday": 3, "PM Peak": 4, "Evening": 5, "Late": 6}


def slot_id(gran, code):
    if gran == "period":
        return PERIOD_ID[code]
    h, m = int(code[:2]), int(code[2:4])
    return 101 + ((h * 60 + m - 300) % 1440) // 15


def load(year):
    out = numbat.build_dataset(year, SRC / str(year), SRC / "2024" / "PTSP Oasis for NUMBAT definitions.xlsx",
                               REPO / "reference" / "station_nlc_2019.csv")
    ll = out["link_loads"]
    codes = ll[["granularity", "slot_code"]].drop_duplicates()
    codes["slot_id"] = [slot_id(g, c) for g, c in zip(codes.granularity, codes.slot_code)]
    ll = ll.merge(codes, on=["granularity", "slot_code"]).assign(mode_id=ll["mode"].map(MODE_ID))
    edges = out["edges"].assign(mode_id=out["edges"]["mode"].map(MODE_ID))
    return ll, edges


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("year", type=int)
    ap.add_argument("--out")
    a = ap.parse_args()
    t = time.perf_counter()
    ll, edges = load(a.year)
    print(f"load {time.perf_counter() - t:.0f}s  link_loads={len(ll):,} edges={len(edges):,}")
    t = time.perf_counter()
    ek = gold.edge_kpis(ll, edges)
    print(f"edge_kpis {time.perf_counter() - t:.1f}s  {len(ek):,} rows")
    print(ek.assign(qhr=ek.slot_id > 100).groupby(["kpi_id", "qhr"]).value.agg(["size", "min", "max"]).to_string())
    t = time.perf_counter()
    rk = gold.rankings(ek, edges)
    print(f"rankings {time.perf_counter() - t:.0f}s  {len(rk):,} rows")
    t = time.perf_counter()
    cm = gold.communities(ek, edges)
    print(f"communities {time.perf_counter() - t:.0f}s  " + ", ".join(f"{k}={len(v):,}" for k, v in cm.items()))
    s = rk[(rk.mode_id == 3) & (rk.kpi_id == 4) & (rk.slot_id == 2) & (rk.day_code == rk.day_code.iloc[0])]
    print(s.sort_values("kpi_value", ascending=False).head(8).to_string())
    if a.out:
        o = Path(a.out)
        o.mkdir(parents=True, exist_ok=True)
        for name, df in {"edge_kpi": ek, "ranking": rk, "edges": edges, **cm}.items():
            df.to_parquet(o / f"{a.year}_{name}.parquet", index=False)
