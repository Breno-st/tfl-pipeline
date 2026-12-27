"""Build the 2019 Service input locally (the 2019 workbooks are not in the lakehouse) and check it.

  python scripts/build_freq19.py            -> checks only (prints the report)
  python scripts/build_freq19.py --out DIR  -> also writes DIR/link_freq_nbt19.parquet + dq_nbt19.csv
                                               (upload with: python scripts/upload_numbat.py --only service19/link_freq_nbt19.parquet)

Service = trains per directed station pair, summed over every line serving the pair (the project invariants, Operations indicators).
Read-only on the workbooks; nothing is written unless --out is given.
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

res = numbat.build_freq19(SRC, REPO / "reference" / "station_nlc_2019.csv")
lf, dq = res["link_freq"], res["dq"]
print(dq[["check_name", "severity", "detail", "value"]].to_string(index=False))
assert not (dq.severity == "error").any(), "data-quality errors above"

per = lf[lf.granularity == "period"]
pair = ["day_code", "mode", "origin_station_id", "dest_station_id"]

# (a) conservation: pair totals add up to the line-level totals, per day and mode
line_tot = per.groupby(["day_code", "mode"]).trains.sum()
pair_tot = per.groupby(pair + ["slot_code"]).trains.sum().groupby(["day_code", "mode"]).sum()
print("\nconservation max |pair - line|:", float((line_tot - pair_tot).abs().max()))

# (b) pairs served by more than one line: the service is the sum, and is larger than any single line's
multi = per.groupby(pair + ["slot_code"]).agg(lines=("line_code", "nunique"), s=("trains", "sum"), mx=("trains", "max"))
m = multi[multi.lines > 1]
print("directed pair-periods with >1 line:", len(m), "of", len(multi), "| sum > max line in", int((m.s > m.mx).sum()))
top = (per[per.day_code == "MTT"].groupby(pair + ["slot_code"]).trains.sum().reset_index()
       .query("slot_code == 'AM Peak'").sort_values("trains", ascending=False).head(5))
print("busiest AM Peak pairs (MTT):\n", top.to_string(index=False))

# (c) coverage: stations and directed pairs per mode
for mode, g in per.groupby("mode"):
    print(f"{mode}: directed pairs={g[['origin_station_id', 'dest_station_id']].drop_duplicates().shape[0]} "
          f"stations={len(set(g.origin_station_id) | set(g.dest_station_id))} days={sorted(g.day_code.unique())}")

if args.out:
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    lf.to_parquet(out / "link_freq_nbt19.parquet", index=False)
    dq.to_csv(out / "dq_nbt19.csv", index=False)
    print("\nwritten to", out)
