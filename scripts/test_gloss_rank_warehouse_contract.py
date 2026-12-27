"""Static contract tests of the GloSS policy B warehouse integration (branch feat/gloss-rank-policy-b).

  python scripts/test_gloss_rank_warehouse_contract.py

The warehouse itself is exercised on Fabric (validate_policy_b.Notebook + sql/v2/19, 19b); this script checks what can be checked from the repository:
the three production loaders and the isolated validation procedure carry the SAME rank expression, the default source is 'sql' (unchanged behaviour),
the only removed lines of the production scripts are the two that had to change, the notebook stages the column with a stable schema and refuses nbt19."""
import ast
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BASE = "8a846b9"
fails, passed = [], 0


def check(name, ok, detail=""):
    global passed
    print(("PASS " if ok else "FAIL ") + name + (f"  {detail}" if detail else ""))
    if ok:
        passed += 1
    else:
        fails.append(name)


def norm(t):
    return re.sub(r"\s+", " ", t).strip()


FILES = {"08": "sql/v2/08_gold_objects.sql", "13": "sql/v2/13_service_nbt19.sql", "14": "sql/v2/14_service_2020_2025.sql", "19": "sql/v2/19_gloss_rank_policy_b_validation.sql"}
TXT = {k: (ROOT / v).read_text(encoding="utf-8") for k, v in FILES.items()}
EXPR = ("CASE WHEN @gloss_rank_source = 'python' THEN gloss_alpha_rnk ELSE DENSE_RANK() OVER (PARTITION BY mode_id, kpi_id, day_code, slot_id ORDER BY gloss_alpha ASC) END")
OLD = "DENSE_RANK() OVER (PARTITION BY mode_id, kpi_id, day_code, slot_id ORDER BY gloss_alpha ASC)"

print("== A. The rank expression")
for k, t in TXT.items():
    check(f"A{k} {FILES[k]} carries the policy B rank expression exactly once", norm(t).count(EXPR) == 1)
check("A5 the ELSE branch is the previous DENSE_RANK of the float alpha (unchanged default semantics)", all(OLD in norm(t) for t in TXT.values()))
check("A6 the default source is 'sql' in every procedure", all(re.search(r"@gloss_rank_source VARCHAR\(6\) = 'sql'", t) for t in TXT.values()))
check("A7 an invalid source and a missing staged rank both THROW", all("@gloss_rank_source NOT IN ('sql', 'python')" in t and "gloss_alpha IS NOT NULL AND gloss_alpha_rnk IS NULL" in t for t in TXT.values()))
others = "".join(p.read_text(encoding="utf-8") for p in (ROOT / "sql/v2").glob("*.sql") if p.name not in {Path(v).name for v in FILES.values()} | {"19b_gloss_rank_policy_b_verify.sql"})
check("A8 THROW 50007, 50008, 50023, 50024, 50036, 50037 are not used by any other script", not any(f"THROW {n}" in others for n in (50007, 50008, 50023, 50024, 50036, 50037)))

print("== B. Production scripts: nothing else removed")
allowed = {"08": ["CREATE PROCEDURE tfl.usp_load_gold @dataset_id VARCHAR(10)", OLD], "13": ["CREATE PROCEDURE tfl.usp_load_service_nbt19", OLD], "14": ["CREATE PROCEDURE tfl.usp_load_service @dataset_id VARCHAR(10)", OLD]}
for k in ("08", "13", "14"):
    d = subprocess.run(["git", "diff", "-U0", BASE, "--", FILES[k]], cwd=ROOT, capture_output=True, text=True, encoding="utf-8").stdout
    removed = [norm(l[1:]) for l in d.splitlines() if l.startswith("-") and not l.startswith("---")]
    check(f"B{k} {FILES[k]}: only the procedure header and the gloss rank line are removed", len(removed) == 2 and all(any(r.startswith(norm(a)) for a in allowed[k]) for r in removed), str(removed))

print("== C. Isolated validation script writes only to val_pb")
code = re.sub(r"--[^\n]*", "", TXT["19"])
writes = re.findall(r"\b(?:INSERT\s+INTO|DELETE\s+FROM|DROP\s+TABLE(?:\s+IF\s+EXISTS)?|CREATE\s+TABLE|DROP\s+PROCEDURE(?:\s+IF\s+EXISTS)?|CREATE\s+PROCEDURE|CREATE\s+SCHEMA)\s+\[?([A-Za-z_0-9]+)\]?", code)
check("C1 every write / DDL target is in schema val_pb (or is the val_pb schema itself)", writes and all(w == "val_pb" for w in writes), str(sorted(set(writes))))
check("C2 the validation script reads only the validation staging", set(re.findall(r"transit_lh\.dbo\.(\w+)", code)) == {"stg_valpb_ranking"})
v = (ROOT / "sql/v2/19b_gloss_rank_policy_b_verify.sql").read_text(encoding="utf-8")
check("C3 the verification script is SELECT only", not re.search(r"\b(INSERT|UPDATE|DELETE|DROP|CREATE|ALTER|TRUNCATE|EXEC)\b", re.sub(r"--[^\n]*", "", v), re.I))

print("== D. compute_gold notebook")
nb = (ROOT / "compute_gold.Notebook/notebook-content.py").read_text(encoding="utf-8")
ast.parse(re.sub(r"^# .*$", "", nb, flags=re.M))
check("D1 the policy flag is a parameter, default False", re.search(r"^gloss_rank_policy = False", nb, re.M) is not None)
check("D2 the ranking staging schema has gloss_alpha_rnk (int) always, NULL when the policy is off", 'gloss_alpha="double", gloss_alpha_rnk="int"' in nb and 'df.assign(gloss_alpha_rnk=np.nan)' in nb)
check("D3 compute and service pass the flag; service19 (nbt19) refuses it", nb.count("gloss_rank_policy=gloss_rank_policy") == 2 and 'assert not gloss_rank_policy, "gloss_rank_policy is not applied to nbt19' in nb)

print(f"\n{passed} passed, {len(fails)} failed")
if fails:
    print("FAILED:", fails)
sys.exit(1 if fails else 0)
