"""Pre-publication guard of the protected frozen-2019 products (fail-closed).

WHY: the corrected GloSS changes one value of the staged 2019 `traffic-distribution.json` (0.1704 -> 0.7264), and `export_static`
rebuilds files from the live code. The guard compares the STAGED export tree (transit_lh Files/export/v2, the thing publish_static.py
uploads) with the approved PUBLISHED baseline recorded in reference/protected_baseline.json (built from the published blobs by
scripts/build_protected_baseline.py) and refuses to publish when a protected product differs.

Detects (each finding names only the path and the kind, never file content):
  MISSING            a protected file of the baseline is absent from the staged tree
  CHANGED            a protected file exists with another size or SHA-256
  UNEXPECTED         a staged file of a protected dataset that is neither in the baseline nor an authorised additive product
  MANIFEST_MISSING   the protected dataset has no entry in the staged manifest.json
  MANIFEST_CHANGED   a baseline key of the dataset entry (manifest.json or meta.json) was removed or changed
  MANIFEST_UNEXPECTED  a new key outside the baseline's `allowed_additions` (the additive feature flags are allowed, nothing else)
  MANIFEST_INCONSISTENT  the dataset's meta.json and its manifest entry differ
  ADDITIVE_INVALID   an authorised additive product is not what it must be (period-distribution: schema, closed GloSS gate, null alphas;
                     operations-synthesis: schema, retained fractions, proportions, no GloSS;
                     community-similarity-robust.json: schema tfl.similarity-robust/1, seeds, min <= median <= max, values consistent, no GloSS;
                     community-similarity-recovered.json: schema tfl.similarity-recovered/1, Absolute cells only, Structure covers the Demand stations, no GloSS;
                     corridor-<day>-<mode>.json: schema, column list, finite numbers or null, statuses in the legend, no GloSS, composite null
                     unless the ratio and speed statuses are OK;
                     communities/<mode>-<traffic|service>-louvain-<day>.json: known name, exact row fields, finite numbers, palette colour, sizes, one row per station, no GloSS)
Allowed: the additive files of `authorized_additive` (e.g. period-distribution.json) and feature flags added to meta.json / manifest.json
(crosslayer, disruption, ...); the entry content of those flags is not judged here (merge_additive_flags.py --check owns it).
meta.json is compared SEMANTICALLY (baseline keys unchanged, flags may be added) so the established additive-manifest lifecycle keeps working;
every other baseline file is compared byte for byte.

There is deliberately NO bypass option: a deliberate change of a protected product means a reviewed change of the baseline file."""
import collections
import fnmatch
import hashlib
import json
import math
import re
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

BASELINE = Path(__file__).resolve().parents[1] / "reference" / "protected_baseline.json"
FORMAT = 1


def sha256_hex(b: bytes) -> str:
    return hashlib.sha256(b).hexdigest()


def load_baseline(path: Path = BASELINE) -> dict:
    """The recorded baseline; a missing or malformed file stops the publication (fail-closed)."""
    try:
        b = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, ValueError) as ex:
        raise SystemExit(f"STOP: the protected-product baseline {path} cannot be read ({type(ex).__name__}); publication refused")
    if b.get("format") != FORMAT or not b.get("datasets"):
        raise SystemExit(f"STOP: {path} is not a format-{FORMAT} protected baseline; publication refused")
    for ds, s in b["datasets"].items():
        for k in ("files", "meta", "manifest_entry", "authorized_additive", "allowed_additions"):
            if k not in s:
                raise SystemExit(f"STOP: {path}: dataset {ds} lacks `{k}`; publication refused")
        if not s["files"] or any(len(v["sha256"]) != 64 for v in s["files"].values()):
            raise SystemExit(f"STOP: {path}: dataset {ds} has no complete SHA-256 inventory; publication refused")
    return b


_Counter = collections.Counter
DISPARITY_OUTGOING_GLOB = "*/disparity-v1/*.json"
DISPARITY_OUTGOING_NAME = re.compile(r"^(mtt|fri|sat|sun)/disparity-v1/(morning|am-peak|midday|pm-peak|evening|late)-(traffic|service)\.json$")
DISPARITY_ROW_FIELDS = ["source", "target", "mode", "weight_original", "s_out", "k_out", "disparity_status", "disparity_not_testable_reason", "alpha_out",
                        "significance", "disparity_rank", "sourceLat", "sourceLng", "targetLat", "targetLng"]


DISPARITY_OUTGOING_QHR_NAME = re.compile(r"^(mtt|fri|sat|sun)/disparity-v1/qhr-(traffic|service)\.json$")
QHR_ACTIVE_SLOTS = 78


DISPARITY_OUTGOING_TABLE_NAME = re.compile(r"^(mtt|fri|sat|sun)/(tube|overground|dlr)/disparity-v1/(edge-ranking|period-correlation-(period|qhr))-(traffic|service)\.json$")
EDGE_RANKING_FIELDS = ["origStation", "destStation", "origNaptanid", "destNaptanid", "year", "day", "interval", "traffic", "sortedRank", "disparityRank", "glossRank",
                       "alpha", "glossAlpha", "disparitySignificance", "disparityStatus", "disparityReason"]


def validate_disparity_outgoing_table(doc, name: str) -> list[str]:
    """Additive 2019 tables (T01.1): `edge-ranking-<kpi>.json` = the 2020-2025 edge-ranking row layout with the outgoing-v1 fields (status TESTABLE / NOT_TESTABLE /
    NOT_ELIGIBLE; rank, alpha and significance null exactly when not TESTABLE, never 0; significance = 1 - alpha within the 6-decimal rounding; year 2019);
    `period-correlation-<period|qhr>-<kpi>.json` = a square symmetric matrix of finite values in [-1, 1] (6 periods or 96 slots)."""
    mt = DISPARITY_OUTGOING_TABLE_NAME.match(name or "")
    if not mt:
        return ["the file name is not <day>/<mode>/disparity-v1/(edge-ranking|period-correlation-<period|qhr>)-<kpi>.json"]
    if mt.group(3) != "edge-ranking":
        cap = 6 if mt.group(4) == "period" else 96          # slots without data are dropped by the export (same layout as period-correlation)
        n = len(doc) if isinstance(doc, list) else 0
        if not (1 <= n <= cap and all(isinstance(r, list) and len(r) == n for r in doc)):
            return [f"not a square matrix of at most {cap} x {cap}"]
        out = []
        if not all(isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) and -1 <= x <= 1 for r in doc for x in r):
            out.append("a value is not finite in [-1, 1]")
        elif any(abs(doc[i][j] - doc[j][i]) > 1e-9 for i in range(n) for j in range(n)):
            out.append("the matrix is not symmetric")
        return out
    if not isinstance(doc, list) or not doc:
        return ["edge-ranking: not a non-empty list"]
    bad = _Counter()
    for r in doc:
        if not isinstance(r, dict) or list(r) != EDGE_RANKING_FIELDS:
            bad["shape"] += 1
            continue
        if r["year"] != 2019:
            bad["year"] += 1
        st = r["disparityStatus"]
        if st not in ("TESTABLE", "NOT_TESTABLE", "NOT_ELIGIBLE"):
            bad["status"] += 1
        elif st == "TESTABLE":
            ok = (isinstance(r["disparityRank"], int) and r["disparityRank"] >= 1 and isinstance(r["alpha"], (int, float)) and 0 <= r["alpha"] <= 1
                  and isinstance(r["disparitySignificance"], (int, float)) and abs(r["disparitySignificance"] - (1 - r["alpha"])) <= 2e-6 and r["disparityReason"] is None)
            bad["testable"] += not ok
        elif not (r["disparityRank"] is None and r["alpha"] is None and r["disparitySignificance"] is None and r["disparityReason"]):
            bad["not_testable"] += 1
    out = [f"{n} rows fail the check `{c}`" for c, n in bad.items() if n]
    if "gloss" in json.dumps([{k: x for k, x in r.items() if k not in ("glossRank", "glossAlpha")} for r in doc[:50] if isinstance(r, dict)]).lower():
        out.append("unexpected GloSS wording")
    return out


def validate_disparity_outgoing_qhr(doc: dict, name: str | None = None) -> list[str]:
    """The additive 2019 quarter-hour Disparity product (schema tfl.disparity-outgoing-qhr/1, outgoing-v1, ADDITIVE_FROZEN_2019): `{meta, slots, edges}` in the backbone-day layout; 78 slots;
    every edge {source, target, mode, sig, w[, c, l]} with arrays of 78 finite numbers; sig in [0, 1] or exactly -1 (no value: NOT_TESTABLE / outside the universe, never 0 for a missing value);
    c / l only for Demand (traffic) and in [0, 1]; one edge per (mode, source, target); a recorded validation status PASS with 0 mismatches; NO GloSS wording."""
    out = []
    if not isinstance(doc, dict) or set(doc) != {"meta", "slots", "edges"}:
        return ["not an object with exactly meta, slots and edges"]
    m, slots, edges = doc["meta"], doc["slots"], doc["edges"]
    if m.get("schema") != "tfl.disparity-outgoing-qhr/1" or m.get("product_version") != "outgoing-v1" or m.get("product_state") != "ADDITIVE_FROZEN_2019":
        out.append("meta: schema / product_version / product_state are not tfl.disparity-outgoing-qhr/1 / outgoing-v1 / ADDITIVE_FROZEN_2019")
    if m.get("dataset") != "nbt19" or m.get("year") != 2019:
        out.append("meta: dataset / year are not nbt19 / 2019")
    val = m.get("validation") or {}
    if val.get("status") != "PASS" or val.get("sig_mismatches_vs_table") != 0:
        out.append("meta: validation status is not PASS with 0 mismatches")
    kpi = m.get("kpi")
    if name is not None:
        mt = DISPARITY_OUTGOING_QHR_NAME.match(name)
        if not mt:
            out.append("the file name is not <day>/disparity-v1/qhr-<traffic|service>.json")
        elif m.get("day") != mt.group(1) or kpi != mt.group(2):
            out.append("meta: day / kpi do not match the file name")
    if not (isinstance(slots, list) and len(slots) == QHR_ACTIVE_SLOTS):
        out.append(f"slots: not {QHR_ACTIVE_SLOTS} quarter-hour slots")
    if not isinstance(edges, list) or not edges:
        return out + ["edges: not a non-empty list"]

    def arr(x, lo, hi, allow_missing=False):
        return (isinstance(x, list) and len(x) == QHR_ACTIVE_SLOTS
                and all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) and (lo <= v <= hi or (allow_missing and v == -1)) for v in x))
    bad, seen = _Counter(), set()
    want = ["source", "target", "mode", "sig", "w"] + (["c", "l"] if kpi == "traffic" else [])
    for e in edges:
        if not isinstance(e, dict) or list(e) != want:
            bad["shape"] += 1
            continue
        k = (e["mode"], e["source"], e["target"])
        bad["duplicate"] += k in seen
        seen.add(k)
        bad["sig"] += not arr(e["sig"], 0.0, 1.0, allow_missing=True)
        bad["w"] += not arr(e["w"], 0.0, 100.0)
        if kpi == "traffic":
            bad["comet"] += not (arr(e["c"], 0.0, 1.0) and arr(e["l"], 0.0, 1.0))
    out += [f"{n} edges fail the check `{c}`" for c, n in bad.items() if n]
    if (m.get("counts") or {}).get("edges") != len(edges):
        out.append("meta.counts.edges does not match")
    if "gloss" in json.dumps(doc).lower():
        out.append("the product mentions GloSS")
    return out


def validate_disparity_outgoing(doc: dict, name: str | None = None) -> list[str]:
    """The additive 2019 Disparity product (schema tfl.disparity-outgoing/1, product_version outgoing-v1, state ADDITIVE_FROZEN_2019): `{meta, rows}` with exactly the row fields above; status TESTABLE
    or NOT_TESTABLE only; a TESTABLE row has alpha_out in [0, 1], significance = 1 - alpha_out and an integer rank >= 1; a NOT_TESTABLE row has null alpha / significance / rank (never 0) and a reason;
    k_out >= 2 <=> TESTABLE; original weights > 0; one row per (mode, source, target); counts consistent; a recorded validation status PASS; NO GloSS wording."""
    out = []
    if not isinstance(doc, dict) or set(doc) != {"meta", "rows"}:
        return ["not an object with exactly meta and rows"]
    m, rows = doc["meta"], doc["rows"]
    if m.get("schema") != "tfl.disparity-outgoing/1" or m.get("product_version") != "outgoing-v1" or m.get("product_state") != "ADDITIVE_FROZEN_2019":
        out.append("meta: schema / product_version / product_state are not tfl.disparity-outgoing/1 / outgoing-v1 / ADDITIVE_FROZEN_2019")
    if m.get("dataset") != "nbt19" or m.get("year") != 2019:
        out.append("meta: dataset / year are not nbt19 / 2019")
    if (m.get("validation") or {}).get("status") != "PASS":
        out.append("meta: validation status is not PASS")
    if name is not None:
        mt = DISPARITY_OUTGOING_NAME.match(name)
        if not mt:
            out.append("the file name is not <day>/disparity-v1/<period slug>-<traffic|service>.json")
        elif m.get("day") != mt.group(1) or m.get("kpi") != mt.group(3):
            out.append("meta: day / kpi do not match the file name")
    if not isinstance(rows, list) or not rows:
        return out + ["rows: not a non-empty list"]

    def fin(x):
        return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)
    bad = _Counter()
    seen = set()
    for r in rows:
        if not isinstance(r, dict) or list(r) != DISPARITY_ROW_FIELDS:
            bad["shape"] += 1
            continue
        key = (r["mode"], r["source"], r["target"])
        if key in seen:
            bad["duplicate"] += 1
        seen.add(key)
        if not (fin(r["weight_original"]) and r["weight_original"] > 0 and fin(r["s_out"]) and isinstance(r["k_out"], int) and r["k_out"] >= 1
                and all(fin(r[c]) for c in ("sourceLat", "sourceLng", "targetLat", "targetLng"))):
            bad["type"] += 1
            continue
        t = r["disparity_status"] == "TESTABLE"
        if r["disparity_status"] not in ("TESTABLE", "NOT_TESTABLE") or t != (r["k_out"] >= 2):
            bad["status"] += 1
        elif t:
            if not (fin(r["alpha_out"]) and 0 <= r["alpha_out"] <= 1 and fin(r["significance"]) and abs(r["significance"] - (1 - r["alpha_out"])) <= 1e-9
                    and isinstance(r["disparity_rank"], int) and r["disparity_rank"] >= 1 and r["disparity_not_testable_reason"] is None):
                bad["testable"] += 1
        elif not (r["alpha_out"] is None and r["significance"] is None and r["disparity_rank"] is None and r["disparity_not_testable_reason"]):
            bad["not_testable"] += 1
    for k, n in bad.items():
        out.append(f"{n} rows fail the check `{k}`")
    c = m.get("counts") or {}
    nt = sum(1 for r in rows if isinstance(r, dict) and r.get("disparity_status") == "TESTABLE")
    if c != {"edges": len(rows), "testable": nt, "not_testable": len(rows) - nt}:
        out.append("meta.counts do not match the rows")
    if "gloss" in json.dumps(doc).lower():
        out.append("the product mentions GloSS")
    return out


def _entry_problems(label: str, base: dict, new: dict, allowed: list[str]) -> list[str]:
    out = []
    for k, v in base.items():
        if k not in new:
            out.append(f"MANIFEST_CHANGED {label}: key `{k}` removed")
        elif new[k] != v:
            out.append(f"MANIFEST_CHANGED {label}: key `{k}` changed")
    for k in new:
        if k not in base and k not in allowed:
            out.append(f"MANIFEST_UNEXPECTED {label}: new key `{k}` is not an allowed additive flag")
    return out


def validate_period_distribution(doc: dict) -> list[str]:
    """A period-distribution is publishable in exactly one of two consistent states of the period-level GloSS: CLOSED (Demand layer gloss {released: false,
    status: RELEASE_GATED} and every Demand alpha null) or RELEASED (gloss {released: true, status: RELEASED} and EVERY Demand row carries a finite alpha in [0, 1]).
    A mixed file (a released state with a null alpha, a closed state with a value, a value outside [0, 1], NaN) is rejected. Schema period-distribution-v1 only."""
    out = []
    if doc.get("schema") != "period-distribution-v1":
        return ["schema is not period-distribution-v1"]
    layers = doc.get("layers") or {}
    dem = layers.get("demand")
    if not isinstance(dem, dict):
        return ["no demand layer"]
    g = dem.get("gloss") or {}
    state = (g.get("released"), g.get("status"))
    if state == (False, "RELEASE_GATED"):
        released = False
    elif state == (True, "RELEASED"):
        released = True
    else:
        return [f"demand layer gloss state {state} is neither (False, RELEASE_GATED) nor (True, RELEASED)"]
    cols = dem.get("columns") or []
    if "gloss_alpha" not in cols:
        out.append("demand layer has no gloss_alpha column")
        return out
    i = cols.index("gloss_alpha")
    n = nulls = values = badval = 0
    for day in (dem.get("data") or {}).values():
        for per in day.values():
            for m in per.values():
                for row in m.get("rows") or []:
                    n += 1
                    x = row[i]
                    if x is None:
                        nulls += 1
                    else:
                        values += 1
                        badval += not (isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) and 0.0 <= x <= 1.0)
    if not released and values:
        out.append(f"{values} of {n} demand rows carry a GloSS alpha value while the layer is RELEASE_GATED (must be null)")
    if released and nulls:
        out.append(f"{nulls} of {n} demand rows have no GloSS alpha while the layer is RELEASED (every connection needs one)")
    if badval:
        out.append(f"{badval} of {n} demand GloSS alphas are not finite proportions in [0, 1]")
    if released and n == 0:
        out.append("layer is RELEASED but has no rows")
    return out


OPS_THRESHOLDS = [5, 10, 20, 30, 50]
OPS_PERIODS = ["Morning", "AM Peak", "Midday", "PM Peak", "Evening", "Late"]


def validate_operations_synthesis(doc: dict) -> list[str]:
    """The operations-synthesis product is publishable only as operations-synthesis-v1: the fixed retained fractions and periods, parallel arrays, every
    Jaccard / retained fraction / NMI / leakage a proportion in [0, 1] or null, tau-b in [-1, 1] or null, finite numbers only, and NO GloSS anywhere
    (GloSS is not part of the Demand-Service comparison)."""
    if doc.get("schema") != "operations-synthesis-v1":
        return ["schema is not operations-synthesis-v1"]
    out = []
    if doc.get("thresholds") != OPS_THRESHOLDS:
        out.append("retained fractions are not 5/10/20/30/50")
    if doc.get("periods") != OPS_PERIODS:
        out.append("periods are not the six NUMBAT period bands")
    fams = doc.get("families")
    if not isinstance(fams, list) or not fams:
        return out + ["no families"]
    if not isinstance(doc.get("divergence"), dict) or not isinstance((doc.get("divergence") or {}).get("rows"), list):
        out.append("no divergence rows")

    def ok_prop(x):
        return x is None or (isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) and 0 <= x <= 1)
    bad = 0
    for f in fams:
        if not (isinstance(f.get("slot"), int) and 1 <= f["slot"] <= 6):
            bad += 1
        for b in ("raw", "disparity"):
            blk = f.get(b) or {}
            for k in ("jaccard", "ret_demand", "ret_service"):
                a = blk.get(k)
                if not isinstance(a, list) or len(a) != len(OPS_THRESHOLDS) or not all(ok_prop(x) for x in a):
                    bad += 1
            t = blk.get("tau_b")
            if t is not None and not (isinstance(t, (int, float)) and math.isfinite(t) and -1 <= t <= 1):
                bad += 1
        for v in (f.get("nmi") or {}).values():
            if v is not None and not ok_prop(v.get("nmi")):
                bad += 1
        lk = f.get("leakage")
        if lk is not None and not all(ok_prop(lk.get(k)) for k in ("structure", "demand", "service", "own_structure", "own_demand", "own_service")):
            bad += 1
    if bad:
        out.append(f"{bad} values or arrays are outside the contract")
    if "gloss" in json.dumps(doc).lower():
        out.append("the product mentions GloSS (not part of the Demand-Service comparison)")
    return out


CORRIDOR_SCHEMA = "tfl.corridor/1"
CORRIDOR_COLUMNS = ["period", "source", "target", "passengers", "trains", "period_hours", "passengers_per_hour", "trains_per_hour", "distance_km", "time_min",
                    "passengers_per_train", "passenger_km_per_hour", "speed_kmh", "composite_intensity", "ppt_status", "pk_status", "speed_status", "composite_status"]
CORRIDOR_NUMERIC = CORRIDOR_COLUMNS[3:14]
CORRIDOR_STATUS = CORRIDOR_COLUMNS[14:]
CORRIDOR_NAME = re.compile(r"^corridor-([a-z]+)-(tube|overground|dlr)\.json$")
# tfl.corridor/2 (T01.1): the same product WITHOUT the retired composite (FINAL_LAYOUT_SCHEMA S05.X1): columns composite_intensity / composite_status removed, every other value unchanged
CORRIDOR_SCHEMA_V2 = "tfl.corridor/2"
CORRIDOR_COLUMNS_V2 = [c for c in CORRIDOR_COLUMNS if not c.startswith("composite")]
CORRIDOR_NUMERIC_V2 = CORRIDOR_COLUMNS_V2[3:13]
CORRIDOR_STATUS_V2 = CORRIDOR_COLUMNS_V2[13:]


def validate_corridor_v2(doc: dict, name: str | None = None) -> list[str]:
    """tfl.corridor/2: the exact v2 column list (no composite), rows of the right width, native periods, finite non-negative numbers or null, statuses inside the legend, a value exactly
    where its status is OK, unique (period, source, target), no composite anywhere except the `retired` note, and NO GloSS wording."""
    if not isinstance(doc, dict) or not isinstance(doc.get("meta"), dict):
        return ["no meta"]
    m = doc["meta"]
    if m.get("schema") != CORRIDOR_SCHEMA_V2 or m.get("schema_version") != 2 or m.get("product") != "corridor-indicators":
        return ["schema is not tfl.corridor/2"]
    if doc.get("columns") != CORRIDOR_COLUMNS_V2:
        return ["columns are not the corridor v2 column list"]
    rows = doc.get("rows")
    if not isinstance(rows, list) or not rows:
        return ["no rows"]
    out = []
    if name is not None:
        mo = CORRIDOR_NAME.match(name)
        if not mo or mo.group(1) != m.get("day") or mo.group(2) != m.get("mode"):
            out.append(f"file name {name} does not match meta day/mode {m.get('day')}/{m.get('mode')}")
    leg, byc = m.get("statuses"), m.get("status_columns")
    if not (isinstance(leg, dict) and isinstance(byc, dict) and set(byc) == set(CORRIDOR_STATUS_V2)
            and all(isinstance(byc[c], dict) and "OK" in byc[c] and set(byc[c]) <= set(leg) for c in CORRIDOR_STATUS_V2)):
        return out + ["meta.statuses / meta.status_columns are missing or inconsistent"]
    ix = {c: i for i, c in enumerate(CORRIDOR_COLUMNS_V2)}
    seen, bad = set(), _Counter()
    for r in rows:
        if not isinstance(r, list) or len(r) != len(CORRIDOR_COLUMNS_V2):
            bad["shape"] += 1
            continue
        k = (r[0], r[1], r[2])
        bad["key"] += r[0] not in OPS_PERIODS or k in seen or not all(isinstance(r[i], str) and r[i] for i in (1, 2))
        seen.add(k)
        bad["num"] += not all(r[ix[c]] is None or (isinstance(r[ix[c]], (int, float)) and not isinstance(r[ix[c]], bool) and math.isfinite(r[ix[c]]) and r[ix[c]] >= 0)
                              for c in CORRIDOR_NUMERIC_V2)
        if not all(isinstance(r[ix[c]], str) and r[ix[c]] in byc[c] for c in CORRIDOR_STATUS_V2):
            bad["legend"] += 1
            continue
        ppt, pk, sp = (r[ix[c]] for c in CORRIDOR_STATUS_V2)
        bad["pair"] += ((ppt == "OK") == (r[ix["passengers_per_train"]] is None) or (pk == "OK") == (r[ix["passenger_km_per_hour"]] is None)
                        or (sp == "OK") == (r[ix["speed_kmh"]] is None))
    out += [f"{v} rows fail the {k} check" for k, v in bad.items() if v]
    rest = {k: v for k, v in m.items() if k != "retired"}
    if "composite" in json.dumps(rest).lower():
        out.append("the v2 product still mentions the retired composite outside meta.retired")
    if "gloss" in json.dumps(doc).lower():
        out.append("the product mentions GloSS (not part of the corridor indicators)")
    return out


def validate_corridor(doc: dict, name: str | None = None) -> list[str]:
    if isinstance(doc, dict) and isinstance(doc.get("meta"), dict) and doc["meta"].get("schema") == CORRIDOR_SCHEMA_V2:
        return validate_corridor_v2(doc, name)
    return validate_corridor_v1(doc, name)


def validate_corridor_v1(doc: dict, name: str | None = None) -> list[str]:
    """A corridor-indicators file is publishable only as tfl.corridor/1: the exact column list, positional rows of the right width, native periods, finite non-negative numbers or
    null, every status inside the file's own legend, value / status pairs consistent (a value exists exactly where its status is OK: the composite is null whenever the ratio status
    or the speed status is not OK, the ratio is null for DATA_SERVICE_INCONSISTENCY), unique (period, source, target) rows (opposite directions are separate rows) and NO GloSS
    wording. `name` (optional) is the file name: its day and mode must equal meta.day / meta.mode."""
    if not isinstance(doc, dict) or not isinstance(doc.get("meta"), dict):
        return ["no meta"]
    m = doc["meta"]
    if m.get("schema") != CORRIDOR_SCHEMA or m.get("schema_version") != 1 or m.get("product") != "corridor-indicators":
        return ["schema is not tfl.corridor/1"]
    if doc.get("columns") != CORRIDOR_COLUMNS:
        return ["columns are not the corridor column list"]
    rows = doc.get("rows")
    if not isinstance(rows, list) or not rows:
        return ["no rows"]
    out = []
    if name is not None:
        mo = CORRIDOR_NAME.match(name)
        if not mo or mo.group(1) != m.get("day") or mo.group(2) != m.get("mode"):
            out.append(f"file name {name} does not match meta day/mode {m.get('day')}/{m.get('mode')}")
    ph = m.get("period_hours")
    if not (isinstance(ph, dict) and list(ph) == OPS_PERIODS
            and all(isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v) and v > 0 for v in ph.values())):
        out.append("meta.period_hours is not the six native periods with positive hours")
    leg, byc = m.get("statuses"), m.get("status_columns")
    if not (isinstance(leg, dict) and "OK" in leg and isinstance(byc, dict) and all(isinstance(byc.get(c), dict) and "OK" in byc[c] and set(byc[c]) <= set(leg)
                                                                                    for c in CORRIDOR_STATUS)):
        return out + ["meta.statuses (code -> text) / meta.status_columns (the codes of every status column) are missing or inconsistent"]
    ix = {c: i for i, c in enumerate(CORRIDOR_COLUMNS)}
    seen = set()
    bad_shape = bad_num = bad_leg = bad_pair = bad_key = 0
    for r in rows:
        if not isinstance(r, list) or len(r) != len(CORRIDOR_COLUMNS):
            bad_shape += 1
            continue
        if r[0] not in OPS_PERIODS or not all(isinstance(r[i], str) and r[i] for i in (1, 2)):
            bad_key += 1
        k = (r[0], r[1], r[2])
        bad_key += k in seen
        seen.add(k)
        bad_num += not all(r[ix[c]] is None or (isinstance(r[ix[c]], (int, float)) and not isinstance(r[ix[c]], bool) and math.isfinite(r[ix[c]]) and r[ix[c]] >= 0)
                           for c in CORRIDOR_NUMERIC)
        if not all(isinstance(r[ix[c]], str) and r[ix[c]] in byc[c] for c in CORRIDOR_STATUS):
            bad_leg += 1
            continue
        ppt, pk, sp, cs = (r[ix[c]] for c in CORRIDOR_STATUS)
        none = {c: r[ix[c]] is None for c in CORRIDOR_NUMERIC}
        both = ppt == "OK" and sp == "OK"
        if ((ppt == "OK") == none["passengers_per_train"] or (pk == "OK") == none["passenger_km_per_hour"] or (sp == "OK") == none["speed_kmh"]
                or (cs == "OK") != both or both == none["composite_intensity"]):
            bad_pair += 1
    if bad_shape:
        out.append(f"{bad_shape} rows do not have {len(CORRIDOR_COLUMNS)} cells")
    if bad_key:
        out.append(f"{bad_key} rows with an unknown period, an empty station id or a duplicate (period, source, target)")
    if bad_num:
        out.append(f"{bad_num} rows with a number that is not finite, non-negative or null")
    if bad_leg:
        out.append(f"{bad_leg} rows with a status outside the legend")
    if bad_pair:
        out.append(f"{bad_pair} rows whose values and statuses disagree (a value only where its status is OK; the composite null unless ratio and speed are OK)")
    if "gloss" in json.dumps(doc).lower():
        out.append("the product mentions GloSS (not part of the corridor indicators)")
    return out


ROBUST_SCHEMA = "tfl.similarity-robust/1"
ROBUST_FILE = "community-similarity-robust.json"
ROBUST_SEEDS = [42, 1, 2, 3, 4, 5]
ROBUST_PAIRS = ["structure_demand", "structure_service", "demand_service"]
ROBUST_LAYERS = ["structure", "demand", "service"]
ROBUST_MODES = ["tube", "overground", "dlr"]


RECOVERED_SCHEMA = "tfl.similarity-recovered/1"
RECOVERED_FILE = "community-similarity-recovered.json"


def validate_similarity_recovered(doc: dict, dataset: str | None = None) -> list[str]:
    """community-similarity-recovered.json (B-01 recovery) is publishable only as tfl.similarity-recovered/1: meta schema / version / product / dataset, cells[mode]['absolute'] with the
    scopes year / day / band (Absolute treatment only: no Disparity treatment, no GloSS), every cell with the three layers, the three NMI pairs in [0, 1] or null and, the point of the
    product, a Structure partition that covers at least the stations of the Demand partition (recovered data: no cell may carry the stale 231-station partition)."""
    out: list[str] = []
    m = doc.get("meta") if isinstance(doc, dict) else None
    if not isinstance(m, dict):
        return ["meta missing"]
    if m.get("schema") != RECOVERED_SCHEMA or m.get("schema_version") != 1 or m.get("product") != "community-similarity-recovered":
        return ["schema is not tfl.similarity-recovered/1"]
    if dataset is not None and m.get("dataset") != dataset:
        out.append(f"meta dataset {m.get('dataset')!r} is not {dataset!r}")
    cells = doc.get("cells")
    if not isinstance(cells, dict) or not cells or not set(cells) <= set(ROBUST_MODES):
        return out + ["cells: modes missing or not within tube / overground / dlr"]

    def num(x):
        return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)

    def check_cell(label: str, c) -> None:
        if not isinstance(c, dict) or not isinstance(c.get("n_common"), int) or set(c.get("nmi") or {}) != set(ROBUST_PAIRS):
            out.append(f"{label}: not a similarity cell (n_common / nmi)")
            return
        if not all(x is None or (num(x) and 0 <= x <= 1) for x in c["nmi"].values()):
            out.append(f"{label}: an NMI outside [0, 1]")
        lay = c.get("layers")
        if not isinstance(lay, dict) or set(lay) != set(ROBUST_LAYERS):
            out.append(f"{label}: layers are not structure / demand / service")
            return
        s, d = lay["structure"], lay["demand"]
        if isinstance(s, dict) and isinstance(d, dict) and isinstance(s.get("stations"), int) and isinstance(d.get("stations"), int) and s["stations"] < d["stations"]:
            out.append(f"{label}: the Structure partition ({s['stations']} stations) does not cover the Demand partition ({d['stations']}): not a recovered cell")

    for mode, treatments in cells.items():
        if not isinstance(treatments, dict) or set(treatments) != {"absolute"}:
            out.append(f"{mode}: treatments must be exactly ['absolute']")
            continue
        sc = treatments["absolute"]
        if not isinstance(sc, dict) or set(sc) != {"year", "day", "band"}:
            out.append(f"{mode}: scopes must be year / day / band")
            continue
        check_cell(f"{mode}.year", sc["year"])
        for d, c in (sc["day"] or {}).items():
            check_cell(f"{mode}.day.{d}", c)
        for d, bands in (sc["band"] or {}).items():
            for p, c in (bands or {}).items():
                check_cell(f"{mode}.band.{d}.{p}", c)
    if "gloss" in json.dumps(doc).lower():
        out.append("the product mentions GloSS (not part of the cross-layer comparisons)")
    return out[:20]


def validate_similarity_robust(doc: dict, dataset: str | None = None) -> list[str]:
    """community-similarity-robust.json is publishable only as tfl.similarity-robust/1: meta schema / version / product / seeds (42, 1, 2, 3, 4, 5) / statistic median / scopes year + day,
    every cell with the three NMI pairs, `values` of exactly len(seeds) numbers in [0, 1] or null, min <= median <= max, n = the count of non-null values, median / min / max consistent with
    the values (median within 1e-4, the 4-decimal rounding), null statistics only when n = 0, stability per layer a proportion or null, finite numbers only, no `band` scope, and NO GloSS
    wording. `dataset` (optional) must equal meta.dataset."""
    if not isinstance(doc, dict) or not isinstance(doc.get("meta"), dict):
        return ["no meta"]
    m = doc["meta"]
    if m.get("schema") != ROBUST_SCHEMA or m.get("schema_version") != 1 or m.get("product") != "community-similarity-robust":
        return ["schema is not tfl.similarity-robust/1"]
    out = []
    if dataset is not None and m.get("dataset") != dataset:
        out.append(f"meta.dataset {m.get('dataset')} is not {dataset}")
    if m.get("seeds") != ROBUST_SEEDS:
        out.append("meta.seeds are not 42, 1, 2, 3, 4, 5")
    if m.get("statistic") != "median" or m.get("scopes") != ["year", "day"] or m.get("pairs") != ROBUST_PAIRS:
        out.append("meta.statistic / scopes / pairs are not median / year, day / the three pairs")
    cells = doc.get("cells")
    if not isinstance(cells, dict) or not cells or not set(cells) <= set(ROBUST_MODES):
        return out + ["cells are missing or hold a mode outside tube / overground / dlr"]

    def num(x):
        return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x) and 0.0 <= x <= 1.0
    bad = {"shape": 0, "number": 0, "order": 0, "consistency": 0, "count": 0, "stability": 0}

    def cell(c):
        if not isinstance(c, dict) or not isinstance(c.get("n_common"), int) or isinstance(c.get("n_common"), bool) or c["n_common"] < 0 or set(c.get("nmi") or {}) != set(ROBUST_PAIRS):
            bad["shape"] += 1
            return
        st = c.get("stability")
        if not isinstance(st, dict) or set(st) != set(ROBUST_LAYERS) or not all(x is None or num(x) for x in st.values()):
            bad["stability"] += 1
        for r in c["nmi"].values():
            vals = r.get("values") if isinstance(r, dict) else None
            if not isinstance(vals, list) or len(vals) != len(ROBUST_SEEDS) or set(r) != {"median", "min", "max", "n", "values"}:
                bad["shape"] += 1
                continue
            if not all(x is None or num(x) for x in vals) or not all(x is None or num(x) for x in (r["median"], r["min"], r["max"])):
                bad["number"] += 1
                continue
            nn = [x for x in vals if x is not None]
            if isinstance(r["n"], bool) or r["n"] != len(nn):
                bad["count"] += 1
                continue
            if not nn:
                bad["consistency"] += not (r["median"] is None and r["min"] is None and r["max"] is None)
                continue
            if r["median"] is None or r["min"] is None or r["max"] is None:
                bad["consistency"] += 1
                continue
            if not (r["min"] <= r["median"] <= r["max"]):
                bad["order"] += 1
            s = sorted(nn)
            med = s[len(s) // 2] if len(s) % 2 else (s[len(s) // 2 - 1] + s[len(s) // 2]) / 2
            bad["consistency"] += not (abs(r["median"] - med) <= 1e-4 and r["min"] == s[0] and r["max"] == s[-1])

    for sc in cells.values():
        if not isinstance(sc, dict) or set(sc) - {"summary"} != {"year", "day"} or not isinstance(sc.get("day"), dict):
            bad["shape"] += 1
            continue
        cell(sc["year"])
        for c in sc["day"].values():
            cell(c)
    out += _robust_summary_problems(m, cells)
    if bad["shape"]:
        out.append(f"{bad['shape']} cells / pairs with the wrong shape (scopes year + day only, three pairs, one value per seed)")
    if bad["number"]:
        out.append(f"{bad['number']} pairs with a value that is not a finite number in [0, 1] or null")
    if bad["count"]:
        out.append(f"{bad['count']} pairs whose n is not the number of non-null values")
    if bad["order"]:
        out.append(f"{bad['order']} pairs violating min <= median <= max")
    if bad["consistency"]:
        out.append(f"{bad['consistency']} pairs whose median / min / max disagree with their values")
    if bad["stability"]:
        out.append(f"{bad['stability']} cells with a stability that is not a proportion or null per layer")
    if "gloss" in json.dumps(doc).lower():
        out.append("the product mentions GloSS (not part of the community similarity)")
    return out


def _robust_summary_problems(m: dict, cells: dict) -> list[str]:
    """Independent recomputation of cells[mode].summary (calendar-weighted mean of the robust daily NMI) from the day cells and meta.calendar_weights. Optional: a file without
    meta.calendar_weights and without summaries is a plain v1 file; a file with one but not the other is refused."""
    import calendar
    weights = m.get("calendar_weights")
    summaries = {k: sc.get("summary") for k, sc in cells.items() if isinstance(sc, dict)}
    if weights is None and not any(summaries.values()):
        return []
    out = []
    days = m.get("days")
    if not isinstance(weights, dict) or not isinstance(days, list) or list(weights) != days or not all(isinstance(w, int) and not isinstance(w, bool) and w > 0 for w in weights.values()):
        return ["meta.calendar_weights must give a positive integer per day category, in the order of meta.days"]
    year = m.get("year")
    if isinstance(year, int) and sum(weights.values()) != (366 if calendar.isleap(year) else 365):
        out.append(f"calendar weights add up to {sum(weights.values())}, not the number of days of {year}")
    flag = m.get("stability_flag")
    if flag != 0.85:
        out.append("meta.stability_flag is not 0.85")
    total = sum(weights.values())
    layers = {"structure_demand": ("structure", "demand"), "structure_service": ("structure", "service"), "demand_service": ("demand", "service")}
    bad = 0
    for mode, summ in summaries.items():
        if not isinstance(summ, dict) or set(summ) != {"statistic", "nmi", "stability"} or set(summ.get("nmi") or {}) != set(ROBUST_PAIRS):
            out.append(f"{mode}: summary missing or with the wrong shape")
            continue
        dc = cells[mode]["day"]
        for pair, r in summ["nmi"].items():
            used = [d for d in weights if d in dc and dc[d]["nmi"][pair]["median"] is not None]
            excl = [d for d in weights if d not in used]
            wsum = sum(weights[d] for d in used)
            want = sum(weights[d] * dc[d]["nmi"][pair]["median"] for d in used) / wsum if wsum else None
            uns = [d for d in used if any(dc[d]["stability"][k] is not None and dc[d]["stability"][k] < 0.85 for k in layers[pair])]
            ok = (r.get("days_used") == used and [e.get("day") for e in r.get("days_excluded", [])] == excl and r.get("weight_used") == wsum and r.get("weight_total") == total
                  and r.get("unstable_days") == uns
                  and ((want is None and r.get("value") is None) or (want is not None and isinstance(r.get("value"), (int, float)) and abs(r["value"] - want) <= 1e-4 and 0 <= r["value"] <= 1))
                  and (r.get("coverage") is not None and abs(r["coverage"] - wsum / total) <= 1e-4))
            if not ok:
                bad += 1
    if bad:
        out.append(f"{bad} summary pairs disagree with the recomputation from the daily cells and the calendar weights")
    return out


COMMUNITY_DAYS_GLOB = "communities/*-louvain-*.json"
COMMUNITY_DAYS_NAME = re.compile(r"^communities/(tube|overground|dlr)-(traffic|service)-louvain-(mon|twt|mtt|fri|sat|sun)\.json$")
COMMUNITY_DAYS_COLUMNS = ["naptanid", "name", "lat", "lng", "community_id", "community_color", "community_size", "modularity"]
COMMUNITY_PALETTE = ["#0019A8", "#E32017", "#FFD300", "#00782A", "#F3A9BB", "#A0A5A9", "#9B0056", "#000000", "#00A0E2", "#76D0BD", "#EE7C0E", "#6950A1",
                     "#84B817", "#CD8B00", "#E86A10", "#00B2A9"]      # = community_align.COMMUNITY_COLORS (the test asserts the equality)


def validate_community_days(rows, name: str | None = None) -> list[str]:
    """A per-day community file (communities/<mode>-<traffic|service>-louvain-<day>.json) is publishable only as a non-empty list of rows with EXACTLY the fields (and field order) of the aggregate
    communities files: naptanid / name strings, lat / lng / modularity finite numbers, community_id and community_size integers (id >= 0, size >= 1), community_color = the palette colour of
    id % 16, community_size = the number of rows of that community, one row per naptanid, one modularity per file, rows sorted by (community_id, naptanid), and NO GloSS wording.
    `name` (optional, the path relative to the dataset folder) must be a known file name (known mode, kpi and day code)."""
    out = []
    if name is not None and not COMMUNITY_DAYS_NAME.match(name):
        out.append("the file name is not communities/<mode>-<traffic|service>-louvain-<day code>.json")
    if not isinstance(rows, list) or not rows:
        return out + ["not a non-empty list of rows"]

    def fin(x):
        return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)

    def integer(x):
        return isinstance(x, int) and not isinstance(x, bool)
    bad = {"shape": 0, "type": 0, "colour": 0, "order": 0}
    ids, counts = [], {}
    for r in rows:
        if not isinstance(r, dict) or list(r) != COMMUNITY_DAYS_COLUMNS:
            bad["shape"] += 1
            continue
        if not (isinstance(r["naptanid"], str) and r["naptanid"] and isinstance(r["name"], str) and fin(r["lat"]) and fin(r["lng"]) and fin(r["modularity"])
                and integer(r["community_id"]) and r["community_id"] >= 0 and integer(r["community_size"]) and r["community_size"] >= 1):
            bad["type"] += 1
            continue
        if r["community_color"] != COMMUNITY_PALETTE[r["community_id"] % len(COMMUNITY_PALETTE)]:
            bad["colour"] += 1
        ids.append(r["naptanid"])
        counts[r["community_id"]] = counts.get(r["community_id"], 0) + 1
    if bad["shape"]:
        out.append(f"{bad['shape']} rows without exactly the fields {COMMUNITY_DAYS_COLUMNS} in that order")
    if bad["type"]:
        out.append(f"{bad['type']} rows with a value of the wrong type or a non-finite number")
    if bad["colour"]:
        out.append(f"{bad['colour']} rows whose colour is not the palette colour of community_id % 16")
    if not bad["shape"] and not bad["type"]:
        if len(set(ids)) != len(ids):
            out.append("a naptanid appears more than once")
        if any(r["community_size"] != counts[r["community_id"]] for r in rows):
            out.append("community_size is not the number of rows of the community")
        if len({r["modularity"] for r in rows}) != 1:
            out.append("more than one modularity in the file")
        if [(r["community_id"], r["naptanid"]) for r in rows] != sorted((r["community_id"], r["naptanid"]) for r in rows):
            out.append("rows are not sorted by (community_id, naptanid)")
    if "gloss" in json.dumps(rows).lower():
        out.append("the product mentions GloSS (not part of the community days)")
    return out


def verify(baseline: dict, manifest: dict, listing: dict, read_bytes, workers: int = 16) -> list[str]:
    """Findings (empty = pass). listing: {path relative to the export root, e.g. 'nbt19/meta.json': size in bytes} of the staged tree;
    read_bytes(path) -> bytes of one staged file (called only for files whose size matches, for meta.json and for authorised products)."""
    problems = []
    by_id = {d.get("id"): d for d in manifest.get("datasets", [])}
    for ds, spec in sorted(baseline["datasets"].items()):
        allowed = spec["allowed_additions"]
        entry = by_id.get(ds)
        if entry is None:
            problems.append(f"MANIFEST_MISSING {ds}: no entry in the staged manifest.json")
        else:
            problems += _entry_problems(f"manifest.json[{ds}]", spec["manifest_entry"], entry, allowed)
        mp = f"{ds}/meta.json"
        if mp not in listing:
            problems.append(f"MISSING {mp}")
        else:
            meta = json.loads(read_bytes(mp).decode("utf-8"))
            problems += _entry_problems(mp, spec["meta"], meta, allowed)
            if entry is not None and meta != entry:
                problems.append(f"MANIFEST_INCONSISTENT {ds}: meta.json and its manifest entry differ")
        files = spec["files"]
        to_hash = []
        for rel, want in sorted(files.items()):
            p = f"{ds}/{rel}"
            if p not in listing:
                problems.append(f"MISSING {p}")
            elif listing[p] != want["size"]:
                problems.append(f"CHANGED {p}: size {listing[p]} != baseline {want['size']}")
            else:
                to_hash.append(p)
        with ThreadPoolExecutor(workers) as pool:
            digests = list(pool.map(lambda p: sha256_hex(read_bytes(p)), to_hash))
        for p, d in zip(to_hash, digests):
            if d != files[p[len(ds) + 1:]]["sha256"]:
                problems.append(f"CHANGED {p}: SHA-256 differs from the published baseline")
        prefix = f"{ds}/"
        authorised = spec["authorized_additive"]
        for p in sorted(listing):
            if not p.startswith(prefix) or p == mp:
                continue
            rel = p[len(prefix):]
            if rel in files:
                continue
            if not any(fnmatch.fnmatchcase(rel, pat) for pat in authorised):
                problems.append(f"UNEXPECTED {p}: not in the baseline and not an authorised additive product")
            elif rel == "period-distribution.json":
                for why in validate_period_distribution(json.loads(read_bytes(p).decode("utf-8"))):
                    problems.append(f"ADDITIVE_INVALID {p}: {why}")
            elif rel == "operations-synthesis.json":
                for why in validate_operations_synthesis(json.loads(read_bytes(p).decode("utf-8"))):
                    problems.append(f"ADDITIVE_INVALID {p}: {why}")
            elif rel == ROBUST_FILE:
                for why in validate_similarity_robust(json.loads(read_bytes(p).decode("utf-8")), ds):
                    problems.append(f"ADDITIVE_INVALID {p}: {why}")
            elif rel == RECOVERED_FILE:
                for why in validate_similarity_recovered(json.loads(read_bytes(p).decode("utf-8")), ds):
                    problems.append(f"ADDITIVE_INVALID {p}: {why}")
            elif fnmatch.fnmatchcase(rel, "corridor-*.json"):
                for why in validate_corridor(json.loads(read_bytes(p).decode("utf-8")), rel):
                    problems.append(f"ADDITIVE_INVALID {p}: {why}")
            elif fnmatch.fnmatchcase(rel, DISPARITY_OUTGOING_GLOB):
                check = (validate_disparity_outgoing_qhr if DISPARITY_OUTGOING_QHR_NAME.match(rel)
                         else validate_disparity_outgoing_table if DISPARITY_OUTGOING_TABLE_NAME.match(rel) else validate_disparity_outgoing)
                for why in check(json.loads(read_bytes(p).decode("utf-8")), rel):
                    problems.append(f"ADDITIVE_INVALID {p}: {why}")
            elif fnmatch.fnmatchcase(rel, COMMUNITY_DAYS_GLOB):
                for why in validate_community_days(json.loads(read_bytes(p).decode("utf-8")), rel):
                    problems.append(f"ADDITIVE_INVALID {p}: {why}")
    return problems


def enforce(lake, src: str, manifest: dict, baseline: dict | None = None) -> None:
    """The publication step: list the staged tree under `src` (OneLake path prefix) and stop (SystemExit) when verify() finds anything."""
    baseline = baseline or load_baseline(BASELINE)
    listing = {p.name[len(src) + 1:]: p.content_length for p in lake.get_paths(path=src, recursive=True)
               if not p.is_directory}

    def read(rel: str) -> bytes:
        return lake.get_file_client(f"{src}/{rel}").download_file().readall()

    problems = verify(baseline, manifest, listing, read)
    n = sum(len(s["files"]) for s in baseline["datasets"].values())
    if problems:
        raise SystemExit("STOP: protected frozen products differ from the approved published baseline "
                         f"{baseline['baseline_version']} - publication refused:\n  " + "\n  ".join(problems[:60])
                         + (f"\n  ... {len(problems) - 60} more" if len(problems) > 60 else ""))
    print(f"protected-product guard: {n:,} files of {', '.join(sorted(baseline['datasets']))} match the published baseline "
          f"{baseline['baseline_version']} (additive products and flags allowed)")
