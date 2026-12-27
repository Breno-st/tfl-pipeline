"""Run read-only SELECTs against transit_wh and print results. Usage (from bt-bck/):
   .venv/Scripts/python.exe ../tfl-fabric/scripts/wh_query.py "SELECT ..." ["SELECT ..."]"""
import sys
sys.path.insert(0, ".")
import app.db
from azure.identity import AzureCliCredential
app.db._credential = AzureCliCredential(process_timeout=120)
from app.db import _get_conn

with _get_conn() as c:
    cur = c.cursor()
    for sql in sys.argv[1:]:
        assert sql.lstrip().upper().startswith(("SELECT", "WITH")), "read-only"
        cur.execute(sql)
        cols = [d[0] for d in cur.description]
        rows = cur.fetchall()
        print("## " + sql[:110].replace("\n", " "))
        print(" | ".join(cols))
        for r in rows:
            print(" | ".join("" if v is None else str(v) for v in r))
        print()
