"""Execute tfl-fabric SQL scripts against transit_wh, batch by batch (split on GO lines).
Stops at the first error. Refuses any statement that writes to the legacy dbo schema.
Usage (from bt-bck/):  .venv/Scripts/python.exe ../tfl-fabric/scripts/wh_run_sql.py <file.sql> [...]"""
import re
import sys
import time
sys.path.insert(0, ".")
import app.db
from azure.identity import AzureCliCredential
app.db._credential = AzureCliCredential(process_timeout=120)
from app.db import _get_conn

WRITE_DBO = re.compile(r"\b(INSERT\s+INTO|DELETE\s+FROM|UPDATE|DROP\s+(TABLE|VIEW)(\s+IF\s+EXISTS)?|TRUNCATE\s+TABLE|"
                       r"ALTER\s+(TABLE|VIEW)|CREATE\s+(TABLE|VIEW))\s+(\[?dbo\]?\.)", re.I)


def batches(path):
    text = open(path, encoding="utf-8").read()
    for b in re.split(r"^\s*GO\s*$", text, flags=re.M | re.I):
        body = "\n".join(l for l in b.splitlines() if not l.strip().startswith("--")).strip()
        if body:
            yield b.strip()


with _get_conn() as conn:
    conn.autocommit = True
    cur = conn.cursor()
    for path in sys.argv[1:]:
        for i, b in enumerate(batches(path), 1):
            if WRITE_DBO.search(re.sub(r"--[^\n]*", "", b)):
                raise SystemExit(f"{path} batch {i}: refuses to write to dbo")
            t0 = time.perf_counter()
            try:
                cur.execute(b)
                out = []
                while True:
                    if cur.description:
                        cols = [d[0] for d in cur.description]
                        out += [" | ".join(cols)] + [" | ".join(map(str, r)) for r in cur.fetchall()]
                    if not cur.nextset():
                        break
            except Exception as e:
                raise SystemExit(f"FAILED {path} batch {i}: {e}\n--- batch start ---\n{b[:600]}")
            print(f"ok {path.split('/')[-1]} batch {i} ({time.perf_counter() - t0:.1f}s)")
            for line in out:
                print("   ", line)
