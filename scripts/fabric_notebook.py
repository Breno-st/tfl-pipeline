import os
"""Create/update a repo notebook in the Fabric workspace and run it (Fabric REST API, Azure CLI login).
Usage:
  python scripts/fabric_notebook.py deploy ingest_numbat
  python scripts/fabric_notebook.py run ingest_numbat years=2020,2021
Notebook source = <name>.Notebook/notebook-content.py (Fabric git format)."""
import base64
import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

WORKSPACE = os.environ.get("FABRIC_WORKSPACE_ID", "<workspace-id>")
API = "https://api.fabric.microsoft.com/v1"
REPO = Path(__file__).resolve().parents[1]


def token():
    out = subprocess.run("az account get-access-token --resource https://api.fabric.microsoft.com",
                         shell=True, capture_output=True, text=True, check=True).stdout
    return json.loads(out)["accessToken"]


def call(method, url, body=None, tok=None):
    req = urllib.request.Request(url if url.startswith("http") else API + url, method=method,
                                 data=None if body is None else json.dumps(body).encode(),
                                 headers={"Authorization": f"Bearer {tok}", "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req) as r:
            data = r.read()
            return r.status, dict(r.headers), (json.loads(data) if data else None)
    except urllib.error.HTTPError as e:
        raise SystemExit(f"{method} {url} -> {e.code}: {e.read().decode()[:800]}")


def wait_lro(headers, tok):
    loc = headers.get("Location")
    while loc:
        time.sleep(int(headers.get("Retry-After", 3)))
        status, headers, body = call("GET", loc, tok=tok)
        if body and body.get("status") in ("Succeeded", "Failed"):
            if body["status"] == "Failed":
                raise SystemExit(f"operation failed: {body}")
            return body


def find(name, tok):
    _, _, body = call("GET", f"/workspaces/{WORKSPACE}/items?type=Notebook", tok=tok)
    return next((i["id"] for i in body["value"] if i["displayName"] == name), None)


def deploy(name):
    tok = token()
    src = (REPO / f"{name}.Notebook" / "notebook-content.py").read_bytes()
    definition = {"format": "fabricGitSource",
                  "parts": [{"path": "notebook-content.py", "payload": base64.b64encode(src).decode(),
                             "payloadType": "InlineBase64"}]}
    nid = find(name, tok)
    if nid:
        status, headers, _ = call("POST", f"/workspaces/{WORKSPACE}/notebooks/{nid}/updateDefinition",
                                  {"definition": definition}, tok)
    else:
        status, headers, _ = call("POST", f"/workspaces/{WORKSPACE}/notebooks",
                                  {"displayName": name, "definition": definition}, tok)
    if status == 202:
        wait_lro(headers, tok)
    print(f"deployed {name} ({'updated' if nid else 'created'}) id={find(name, tok)}")


def run(name, params, attempts=20):
    """Run and wait. The capacity runs one Spark session at a time: a 'TooManyRequestsForCapacity'
    rejection is retried every 60 s (the previous session is still shutting down)."""
    for attempt in range(1, attempts + 1):
        try:
            return _run_once(name, params)
        except SystemExit as e:
            if "TooManyRequestsForCapacity" not in str(e) or attempt == attempts:
                raise
            print(f"capacity busy, retrying in 60 s ({attempt}/{attempts})", flush=True)
            time.sleep(60)


def _run_once(name, params):
    tok = token()
    nid = find(name, tok) or sys.exit(f"{name} not found — deploy first")
    body = {"executionData": {"parameters": {k: {"value": v, "type": "string"} for k, v in params.items()}}}
    _, headers, _ = call("POST", f"/workspaces/{WORKSPACE}/items/{nid}/jobs/instances?jobType=RunNotebook", body, tok)
    loc = headers["Location"]
    t0 = time.time()
    while True:
        time.sleep(15)
        tok = token() if time.time() - t0 > 2400 else tok
        try:
            _, _, job = call("GET", loc, tok=tok)
        except urllib.error.URLError as e:     # transient network/TLS hiccup while polling
            print(f"[{time.time() - t0:5.0f}s] poll failed ({e.reason}), retrying", flush=True)
            continue
        print(f"[{time.time() - t0:5.0f}s] {job['status']}", flush=True)
        if job["status"] in ("Completed", "Failed", "Cancelled", "Deduped"):
            if job["status"] != "Completed":
                raise SystemExit(f"job {job['status']}: {json.dumps(job.get('failureReason'))[:1500]}")
            return


if __name__ == "__main__":
    cmd, name, *rest = sys.argv[1:]
    {"deploy": lambda: deploy(name), "run": lambda: run(name, dict(a.split("=", 1) for a in rest))}[cmd]()
