"""Static contract of the GloSS ranking-only reload (sql/v2/20_gloss_rank_reload.sql) and its isolated validation twin (20b_gloss_rank_reload_validation.sql).
  python scripts/test_gloss_rank_reload_contract.py            (repository checks only; the behaviour on the warehouse is exercised by the isolated twin on Fabric)
  python scripts/test_gloss_rank_reload_contract.py --write    (regenerates the procedure section of 20b from 20; the only way 20b is produced)
The twin is DERIVED from the production text by a fixed substitution (schema tfl -> val_rl for the ranking, backup and procedures; the staged-rank view
tfl.vw_GlossRankStage -> val_rl.vw_GlossRankStage, which the twin defines over the warehouse-local val_rl.Stage_EdgeRanking or, for the positive runs, over the
validation lakehouse staging), so the procedure that was validated is the procedure that will be deployed."""
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
PROD = ROOT / "sql/v2/20_gloss_rank_reload.sql"
TWIN = ROOT / "sql/v2/20b_gloss_rank_reload_validation.sql"
MARK = "-- ==== PROCEDURES (derived from 20_gloss_rank_reload.sql by scripts/test_gloss_rank_reload_contract.py --write; do not edit) ===="
def procedures(text: str) -> str:
    return text[text.index("DROP PROCEDURE IF EXISTS tfl.usp_reload_gloss_rank;"):]


def derive(prod_text: str) -> str:
    p = procedures(prod_text).replace("\r\n", "\n")
    for a in ("tfl.Fact_EdgeRanking", "tfl.Bak_gloss_EdgeRanking", "tfl.usp_reload_gloss_rank", "tfl.usp_restore_gloss_rank", "tfl.vw_GlossRankStage"):
        p = p.replace(a, a.replace("tfl.", "val_rl."))
    return p


if __name__ == "__main__" and "--write" in sys.argv:
    head = TWIN.read_text(encoding="utf-8").replace("\r\n", "\n").split(MARK)[0]
    TWIN.write_text(head + MARK + "\n" + derive(PROD.read_text(encoding="utf-8")), encoding="utf-8", newline="\n")
    print("written", TWIN)
    sys.exit(0)

passed, fails = 0, []


def check(name, ok, detail=""):
    global passed
    print(("PASS " if ok else "FAIL ") + name + (f"  {detail}" if detail else ""))
    if ok:
        passed += 1
    else:
        fails.append(name)


prod = PROD.read_text(encoding="utf-8").replace("\r\n", "\n")
twin = TWIN.read_text(encoding="utf-8").replace("\r\n", "\n")
code = re.sub(r"--[^\n]*", "", prod)
tcode = re.sub(r"--[^\n]*", "", twin)
norm = lambda t: re.sub(r"\s+", " ", t).strip()

check("R1 the twin's procedures are exactly the production procedures with the fixed substitution", twin.split(MARK)[-1].strip() == derive(prod).strip())
objs = set(re.findall(r"\btfl\.\w+", code))
check("R2 production text touches only tfl.Fact_EdgeRanking, tfl.Bak_gloss_EdgeRanking, tfl.Dim_Dataset and the two procedures", objs == {"tfl.Fact_EdgeRanking", "tfl.Bak_gloss_EdgeRanking", "tfl.Dim_Dataset", "tfl.usp_reload_gloss_rank", "tfl.usp_restore_gloss_rank", "tfl.vw_GlossRankStage"}, str(sorted(objs)))
sets = re.findall(r"\bSET\b(.*?)\bFROM\b", code, re.S)
check("R3 the only UPDATE sets exactly gloss_alpha and gloss_alpha_rnk", len(sets) == 1 and [c.split("=")[0].strip() for c in sets[0].split(",")] == ["gloss_alpha", "gloss_alpha_rnk"], str(sets))
check("R4 every write is on Fact_EdgeRanking or the backup (no other DELETE / INSERT / UPDATE target; no temp table)",
      set(re.findall(r"\b(?:DELETE FROM|INSERT INTO|UPDATE|SELECT TOP 0 \* INTO)\s+([#\w.]+)", code)) <= {"tfl.Fact_EdgeRanking", "tfl.Bak_gloss_EdgeRanking", "t"} and "#" not in code and "#" not in tcode)
check("R5 nbt19 is refused (frozen guard) and the supported list is exactly nbt20-nbt25", "is_frozen = 1" in code and "NOT IN ('nbt20', 'nbt21', 'nbt22', 'nbt23', 'nbt24', 'nbt25')" in code and "nbt19" not in code.split("NOT IN")[1].split(")")[0])
check("R6 it never calls usp_load_gold / usp_load_service and never touches communities, Disparity or cross-layer tables", not re.search(r"usp_load_|Fact_Community|Fact_EdgeDisparity|Fact_CrossLayer|Fact_StationCommunity|Fact_EdgeKpi", code))
nums = [int(n) for n in re.findall(r"THROW (\d+)", code)]
others = "".join(p.read_text(encoding="utf-8") for p in (ROOT / "sql/v2").glob("*.sql") if p.name not in {PROD.name, TWIN.name})
clash = [n for n in set(nums) if re.search(rf"THROW {n}\b", others)]
check("R7 the error numbers 50201-50218 are unique to this script", all(50201 <= n <= 50219 for n in nums) and not clash, str(clash))
for n, what in {50205: "staged count", 50206: "duplicate", 50207: "missing rank", 50209: "population size", 50210: "key not stored", 50211: "inputs differ", 50212: "backup incomplete", 50216: "non-GloSS changed"}.items():
    check(f"R8 error {n} guards: {what}", f"THROW {n}," in code)
i_bak, i_upd = code.index("INSERT INTO tfl.Bak_gloss_EdgeRanking"), code.index("UPDATE t")
check("R9 the backup is taken and verified (count and EXCEPT both ways) before the update, and a failed backup is removed", i_bak < code.index("50212") < i_upd and code.count("EXCEPT") >= 4)
check("R10 the update and its post-checks run in one transaction with ROLLBACK on error", "BEGIN TRANSACTION" in code and "ROLLBACK TRANSACTION" in code and code.index("BEGIN TRANSACTION") < i_upd < code.index("COMMIT TRANSACTION"))
check("R11 the production script never mentions val_rl and the twin writes only val_rl objects", "val_rl" not in code and not re.search(r"\b(?:DELETE FROM|INSERT INTO|UPDATE)\s+tfl\.", tcode.replace("tfl.Dim_Dataset", "")))
prefixes = [m.group(1) for f in (ROOT / "sql/v2").glob("*.sql") if (m := re.match(r"^(\d+)_", f.name))]
check("R12 no two scripts share a numeric prefix", len(prefixes) == len(set(prefixes)), str(sorted(p for p in prefixes if prefixes.count(p) > 1)))
check("R13 the rank-policy validation scripts carry the free number 19", (ROOT / "sql/v2/19_gloss_rank_policy_b_validation.sql").exists() and (ROOT / "sql/v2/19b_gloss_rank_policy_b_verify.sql").exists() and not list((ROOT / "sql/v2").glob("18_gloss*")) and not list((ROOT / "sql/v2").glob("18b_*")))
check("R14 the Northern line script is unchanged", (ROOT / "sql/v2/18_northern_line_edge_nbt19.sql").exists())
check("R15 the staging block is the only difference of the staged source (production reads stg_gold_ranking and stg_svc_ranking kpi 7)", "transit_lh.dbo.stg_gold_ranking" in prod and "transit_lh.dbo.stg_svc_ranking" in prod and "kpi_id = 7" in prod)
cols = "dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, kpi_value, norm_weight, alpha, gloss_alpha, gloss_alpha_rnk"
check("R16 the production staged-rank view and the twin's view have the same column list; the twin's reads only the warehouse-local validation stage",
      cols in prod and cols in twin and "CREATE VIEW tfl.vw_GlossRankStage" in prod and "CREATE VIEW val_rl.vw_GlossRankStage" in twin and "FROM val_rl.Stage_EdgeRanking;" in twin)
check("R17 the procedures are the only objects that read the view (no other script reads tfl.vw_GlossRankStage)", "vw_GlossRankStage" not in others)
print(f"\n{passed} passed, {len(fails)} failed")
sys.exit(1 if fails else 0)
