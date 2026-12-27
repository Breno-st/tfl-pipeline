"""Build the 2019 RAW passenger loads (edge weights of the 2019 traffic communities) locally and check them.

  python scripts/build_loads19.py            -> checks only (prints the report)
  python scripts/build_loads19.py --out DIR  -> also writes DIR/link_load_nbt19.parquet + dq_nbt19.csv
                                                (upload with: python scripts/upload_numbat.py --only loads19/link_load_nbt19.parquet)

Community detection uses RAW counts (passengers per directed station pair, summed over every line), never the min-max
normalised KPI or a significance (the project invariants, Communities). The 2019 raw loads are not in the warehouse (the frozen
2019 tables hold only the normalised, first-line-per-pair legacy KPI), so they come straight from the 2019 workbooks,
resolved with the same legacy crosswalk as the frozen 2019 edges. Read-only on the workbooks unless --out is given.
"""
import os
import argparse
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO / "pipeline"))
import numbat  # noqa: E402

SRC = Path(os.environ.get("NUMBAT_SRC", "<path-to-numbat-workbooks>")) / "2019"

ap = argparse.ArgumentParser()
ap.add_argument("--out")
args = ap.parse_args()

res = numbat.build_loads19(SRC, REPO / "reference" / "station_nlc_2019.csv")
ll, dq = res["link_load"], res["dq"]
print(dq[["check_name", "severity", "detail", "value"]].to_string(index=False))
assert not (dq.severity == "error").any(), "data-quality errors above"

per = ll[ll.granularity == "period"]
pair = ["day_code", "mode", "origin_station_id", "dest_station_id"]
line_tot = per.groupby(["day_code", "mode"]).passengers.sum()
pair_tot = per.groupby(pair + ["slot_code"]).passengers.sum().groupby(["day_code", "mode"]).sum()
print("\nconservation max |pair - line|:", float((line_tot - pair_tot).abs().max()))
multi = per.groupby(pair + ["slot_code"]).agg(lines=("line_code", "nunique"))
print("directed pair-periods with >1 line:", int((multi.lines > 1).sum()), "of", len(multi))
for mode, g in per.groupby("mode"):
    print(f"{mode}: {g[['origin_station_id', 'dest_station_id']].drop_duplicates().shape[0]} directed pairs, "
          f"{len(set(g.origin_station_id) | set(g.dest_station_id))} stations, {g.passengers.sum():,.0f} passengers (all days, periods)")

if args.out:
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    ll.to_parquet(out / "link_load_nbt19.parquet", index=False)
    dq.to_csv(out / "dq_nbt19.csv", index=False)
    print("written", out / "link_load_nbt19.parquet", f"({len(ll):,} rows)")
