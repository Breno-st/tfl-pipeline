"""Read-only inventory of the live transit_wh warehouse (tables, columns, row counts, distinct keys).
Run with bt-bck's venv from bt-bck/:  .venv/Scripts/python.exe ../tfl-fabric/scripts/wh_inventory.py"""
import sys
sys.path.insert(0, ".")
import app.db
from azure.identity import AzureCliCredential
app.db._credential = AzureCliCredential(process_timeout=120)  # az on Windows can exceed the 10 s default
from app.db import _get_conn

with _get_conn() as c:
    cur = c.cursor()
    cur.execute("""SELECT t.TABLE_NAME, t.TABLE_TYPE FROM INFORMATION_SCHEMA.TABLES t
                   WHERE t.TABLE_SCHEMA='dbo' ORDER BY t.TABLE_TYPE, t.TABLE_NAME""")
    objs = cur.fetchall()
    for name, typ in objs:
        cur.execute("SELECT COLUMN_NAME, DATA_TYPE FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA='dbo' AND TABLE_NAME=? ORDER BY ORDINAL_POSITION", name)
        cols = ", ".join(f"{a}:{b}" for a, b in cur.fetchall())
        n = ""
        if typ == "BASE TABLE":
            cur.execute(f"SELECT COUNT_BIG(*) FROM dbo.[{name}]")
            n = f"{cur.fetchone()[0]:,} rows"
        print(f"{typ[:5]} {name} {n}\n      {cols}")
