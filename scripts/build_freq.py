"""Build the Service input (Link_Frequencies) of the 2020+ datasets locally and check it.

  python scripts/build_freq.py                     -> every year 2020-2025, checks only
  python scripts/build_freq.py --years 2025 --out service
                                                   -> also writes service/link_freq_nbt25.parquet + dq_nbt25.csv
  upload: python scripts/upload_numbat.py            (the plan lists service/link_freq_nbt<yy>.parquet)

Service = trains per directed station pair, summed over every line serving the pair (the project invariants).
The stations and edges are exactly the dataset's traffic ones: numbat.build_dataset is run on the same workbooks and
the frequency rows take the station pair of the same NUMBAT link (numbat.build_freq). Read-only on the workbooks.
"""
import os
import argparse
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipeline"))
import numbat  # noqa: E402

SRC = Path(os.environ.get("NUMBAT_SRC", "<path-to-numbat-workbooks>"))
OASIS = SRC / "2024" / "PTSP Oasis for NUMBAT definitions.xlsx"
SEED = REPO / "reference" / "station_nlc_2019.csv"

ap = argparse.ArgumentParser()
ap.add_argument("--years", default="2020,2021,2022,2023,2024,2025")
ap.add_argument("--out")
args = ap.parse_args()

for year in [int(y) for y in args.years.split(",")]:
    folder = SRC / str(year)
    ds = numbat.build_dataset(year, folder, OASIS, SEED)
    res = numbat.build_freq(year, folder, ds["link_loads"])
    lf, dq = res["link_freq"], res["dq"]
    print(f"\n=== nbt{year % 100:02d} ===")
    print(dq[dq.severity != "info"][["check_name", "severity", "detail", "value"]].to_string(index=False)
          if (dq.severity != "info").any() else "no warnings")
    assert not (dq.severity == "error").any(), "data-quality errors above"

    per = lf[lf.granularity == "period"]
    pair = ["day_code", "mode", "origin_station_id", "dest_station_id"]
    # (a) conservation: pair totals add up to the line-level totals
    line_tot = per.groupby(["day_code", "mode"]).trains.sum()
    pair_tot = per.groupby(pair + ["slot_code"]).trains.sum().groupby(["day_code", "mode"]).sum()
    print("conservation max |pair - line|:", float((line_tot - pair_tot).abs().max()))
    # (b) the Service graph lives on the dataset's edges
    e = ds["edges"][["mode", "origin_station_id", "dest_station_id"]].drop_duplicates()
    sp = per[["mode", "origin_station_id", "dest_station_id"]].drop_duplicates()
    off = sp.merge(e, how="left", indicator=True).query("_merge == 'left_only'")
    print(f"edges={len(e)} service pairs={len(sp)} outside the edges={len(off)}")
    # (c) per mode
    for mode, g in per.groupby("mode"):
        print(f"  {mode}: pairs={g[['origin_station_id', 'dest_station_id']].drop_duplicates().shape[0]} "
              f"trains/day(MTT|TWT)={g[g.day_code.isin(['MTT', 'TWT'])].groupby('day_code').trains.sum().round().to_dict()}")
    if args.out:
        out = Path(args.out)
        out.mkdir(parents=True, exist_ok=True)
        lf.to_parquet(out / f"link_freq_nbt{year % 100:02d}.parquet", index=False)
        dq.to_csv(out / f"dq_nbt{year % 100:02d}.csv", index=False)
        print("written", out / f"link_freq_nbt{year % 100:02d}.parquet")
