# Fabric notebook source

# METADATA ********************

# META {
# META   "kernel_info": {
# META     "name": "jupyter",
# META     "jupyter_kernel_name": "python3.11"
# META   },
# META   "dependencies": {
# META     "lakehouse": {
# META       "default_lakehouse": "<lakehouse-id>",
# META       "default_lakehouse_name": "transit_lh",
# META       "default_lakehouse_workspace_id": "<workspace-id>",
# META       "known_lakehouses": [
# META         {
# META           "id": "<lakehouse-id>"
# META         }
# META       ]
# META     }
# META   }
# META }

# CELL ********************

# run_sql — execute tfl-fabric SQL scripts against transit_wh from inside Fabric
# ------------------------------------------------------------------------------
# Same behaviour as scripts/wh_run_sql.py (split on GO, stop at first error, refuse writes to dbo),
# for when port 1433 is not reachable from the workstation. Scripts are read from
# Files/sql/<name>; result sets and timings go to Files/logs/run_sql.log.
# Driven by scripts/run_sql_remote.py (uploads the files, runs this notebook, prints the log).

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# PARAMETERS CELL ********************

scripts = ""

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }

# CELL ********************

import os
import re
import struct
import time
import traceback

import pyodbc

HOST = "<warehouse-sql-endpoint>"
ROOT = "/lakehouse/default/Files"
LOG = f"{ROOT}/logs/run_sql.log"
WRITE_DBO = re.compile(r"\b(INSERT\s+INTO|DELETE\s+FROM|UPDATE|DROP\s+(TABLE|VIEW)(\s+IF\s+EXISTS)?|TRUNCATE\s+TABLE|"
                       r"ALTER\s+(TABLE|VIEW)|CREATE\s+(TABLE|VIEW))\s+(\[?dbo\]?\.)", re.I)
lines = []


def log(msg):
    print(msg)
    lines.append(str(msg))
    os.makedirs(os.path.dirname(LOG), exist_ok=True)
    with open(LOG, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines))


def batches(text):
    for b in re.split(r"^\s*GO\s*$", text, flags=re.M | re.I):
        if "\n".join(l for l in b.splitlines() if not l.strip().startswith("--")).strip():
            yield b.strip()


def connect():
    tok = notebookutils.credentials.getToken("https://database.windows.net/").encode("utf-16-le")
    return pyodbc.connect(f"Driver={{ODBC Driver 18 for SQL Server}};Server={HOST},1433;Database=transit_wh;"
                          "Encrypt=yes;TrustServerCertificate=no;",
                          attrs_before={1256: struct.pack(f"<I{len(tok)}s", len(tok), tok)}, autocommit=True)


def run(cur, name):
    text = open(f"{ROOT}/sql/{name}", encoding="utf-8").read()
    for i, b in enumerate(batches(text), 1):
        if WRITE_DBO.search(re.sub(r"--[^\n]*", "", b)):
            raise RuntimeError(f"{name} batch {i}: refuses to write to dbo")
        t0 = time.perf_counter()
        try:
            cur.execute(b)
            out = []
            while True:
                if cur.description:
                    out += [" | ".join(d[0] for d in cur.description)]
                    out += [" | ".join(map(str, r)) for r in cur.fetchall()]
                if not cur.nextset():
                    break
        except Exception as e:
            raise RuntimeError(f"FAILED {name} batch {i}: {e}\n--- batch start ---\n{b[:600]}")
        log(f"ok {name} batch {i} ({time.perf_counter() - t0:.1f}s)")
        for line in out:
            log(f"    {line}")


try:
    with connect() as cn:
        cur = cn.cursor()
        for name in [s.strip() for s in scripts.split(",") if s.strip()]:
            run(cur, name)
    log("DONE")
except Exception:
    log(traceback.format_exc())
    raise

# METADATA ********************

# META {
# META   "language": "python",
# META   "language_group": "jupyter_python"
# META }
