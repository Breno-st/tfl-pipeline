"""Edge-closure (disruption-consequence) model, HO-004. Pure numpy / scipy: runs locally on warehouse snapshots and in compute_gold mode=disruption.

QUESTION: if the directed physical connection e = (i -> j) becomes unavailable, how much worse do the represented passenger journeys become?
This is a COUNTERFACTUAL edge-removal calculation. It is NOT a prediction that e will fail, a failure probability, a reliability or capacity study,
or a forecast of passenger behaviour during a disruption.

Model (model_version CLOSURE_MODEL_VERSION):
  graph      one directed graph per mode; nodes = the stations of the dataset's accepted edge set, directed edges = its accepted directed station pairs
             (tfl.Dim_EdgeDataset). Transfers between modes and walking links are not modelled.
  impedance  IMPEDANCE_SCHEDULED (primary): the time of a directed pair is the scheduled time_min of its FASTEST line (tfl.Fact_LineEdge, minutes). A passenger takes the
             cheapest parallel line, as in the thesis graph (one relationship per line, Dijkstra picks the cheapest). Scheduled / modelled time, not observed.
  closure    the directed edge e = (i -> j) is removed with every parallel line of that pair in that direction; (j -> i) and every other pair stay.
  demand     OD passengers per (day, period) of tfl.Fact_OD_Demand, original values. ODs with origin = destination use no link: reported, never in a denominator.
  affected   an OD journey is AFFECTED by e when e lies on a shortest path of the OD (d(o,i) + w_e + d(j,d) = d(o,d)) AND the best path without e is strictly longer
             (reroutable: delta > 0) or does not exist (disconnected). A journey with an equally fast alternative has delta = 0 and is NOT affected. This set does
             not depend on how ties between equal-time paths are broken.
  disconnected  no path without e: classified DISCONNECTED, never an infinite or artificial delay, never zero, never forced onto foot.

Metrics per (edge, day, period): affected / reroutable / disconnected volumes; mean_delay_through_min = sum(q * delta) / sum(q) over EVERY journey whose shortest path uses e and that still has a
path (equal-time alternatives count with delta = 0: the population of the historical EDIT); affected share and disconnected-demand share of the represented demand (o != d,
reachable); mean additional journey time of the REROUTABLE affected journeys (disconnected ones are kept separate); passenger-hours lost = sum(q * delta) / 60 over
the reroutable affected journeys (delta in minutes); passenger-weighted mean detour ratio T(-e)/T. Units: passengers are the band totals of the source (journeys in
the period), so passenger-hours lost are per period band.

HISTORICAL variant (historical_edit, provenance only): the thesis executable did NOT remove the edge: it replaced the time of the segment (every parallel line) by the walking
time 60 * D / walk_speed and kept it in the graph, so no OD could ever be disconnected; EDIT = sum(q * delta) / sum(q) over the ODs whose accepted path uses the segment.
"""
from __future__ import annotations

import numpy as np
import pandas as pd
from scipy.sparse import csr_matrix
from scipy.sparse.csgraph import dijkstra

CLOSURE_MODEL_VERSION = "closure-v1"
IMPEDANCE_SCHEDULED = "fastest-line-time-v1"                       # primary: only authoritative scheduled segment times
IMPEDANCE_IMPUTED = "fastest-line-time-v1+median-speed-imputation"  # sensitivity: untimed edges get distance / the mode's median scheduled speed
TOL = 1e-9
CONNECTOR_MIN = 1e-6                                         # routable time of a zero-distance, zero-time interchange connector
OD_MODE = {"DLR": 1, "LO": 2, "LU": 3}          # tfl.Fact_OD_Demand.od_mode -> tfl.Dim_Mode.mode_id
CLOSURE_COLS = ["dataset_id", "model_version", "impedance_version", "mode_id", "origin_station_id", "dest_station_id", "day_code", "slot_id", "edge_time_source",
                "outside_network_od_demand", "represented_od_demand", "self_od_demand", "unreachable_od_demand", "through_od_volume", "affected_volume", "affected_share",
                "reroutable_volume", "disconnected_volume", "disconnected_share", "disconnected_share_of_affected", "mean_delay_min", "through_reroutable_volume", "mean_delay_through_min",
                "passenger_hours_lost", "mean_detour_ratio", "max_delay_min", "n_affected_od", "n_disconnected_od", "n_negative_delta"]


class Network:
    """Directed graph of one mode: nodes (station ids, sorted), edges with time (minutes) and distance (km)."""

    def __init__(self, edges: pd.DataFrame):
        e = edges.sort_values(["origin_station_id", "dest_station_id"]).reset_index(drop=True)
        self.nodes = sorted(set(e.origin_station_id) | set(e.dest_station_id))
        self.ix = {s: i for i, s in enumerate(self.nodes)}
        self.n = len(self.nodes)
        self.edges = e
        self.i = e.origin_station_id.map(self.ix).to_numpy()
        self.j = e.dest_station_id.map(self.ix).to_numpy()
        self.w = e.time_min.to_numpy(dtype=float)
        self.dist = e.distance_km.to_numpy(dtype=float)
        self.time_source = e.time_source.to_numpy() if "time_source" in e.columns else np.array(["SCHEDULED"] * len(e))

    def csr(self, w=None, drop: int | None = None) -> csr_matrix:
        w = self.w if w is None else w
        keep = np.ones(len(w), bool)
        if drop is not None:
            keep[drop] = False
        return csr_matrix((w[keep], (self.i[keep], self.j[keep])), shape=(self.n, self.n))

    def all_pairs(self, w=None) -> np.ndarray:
        return dijkstra(self.csr(w), directed=True)


def build_network(edges: pd.DataFrame, line_times: pd.DataFrame, mode_id: int, impute: bool = False, stations: pd.DataFrame | None = None) -> tuple["Network", pd.DataFrame]:
    """edges: Dim_EdgeDataset rows (mode_id, origin_station_id, dest_station_id, distance_km); line_times: Fact_LineEdge rows (mode_id, origin, dest, line_code, time_min).
    Primary (impute=False): only the edges that have a positive scheduled time are routable; the rest are returned and reported, never given an invented time.
    Sensitivity (impute=True): an untimed edge gets time = distance / (median scheduled speed of the mode's timed edges), flagged time_source IMPUTED. An edge without a stored
    distance (the 2019 Northern line) takes the geodesic distance of its stations' coordinates (stations: station_id, lat, lon), the method that defines Dim_EdgeDataset.distance_km."""
    e = edges[edges.mode_id == mode_id][["origin_station_id", "dest_station_id", "distance_km"]].drop_duplicates()
    t = line_times[(line_times.mode_id == mode_id) & (line_times.time_min > 0)].groupby(["origin_station_id", "dest_station_id"], as_index=False).time_min.min()
    m = e.merge(t, on=["origin_station_id", "dest_station_id"], how="left")
    m["time_source"] = np.where(m.time_min.notna(), "SCHEDULED", "MISSING")
    # zero-distance, zero-time interchange connectors between stations of one complex (scheduled 0 km / 0 min): routable at CONNECTOR_MIN (sparse graphs drop true zero weights)
    zero = line_times[(line_times.mode_id == mode_id) & (line_times.time_min == 0)][["origin_station_id", "dest_station_id"]].drop_duplicates().assign(_z=True)
    m = m.merge(zero, on=["origin_station_id", "dest_station_id"], how="left")
    con = m.time_min.isna() & m._z.fillna(False).astype(bool) & (m.distance_km.fillna(-1) == 0)
    m.loc[con, "time_min"], m.loc[con, "time_source"] = CONNECTOR_MIN, "CONNECTOR"
    m = m.drop(columns="_z")
    if impute:
        if stations is not None:
            c = stations.set_index("station_id")[["lat", "lon"]]
            lat1, lon1 = m.origin_station_id.map(c.lat).to_numpy(float), m.origin_station_id.map(c.lon).to_numpy(float)
            lat2, lon2 = m.dest_station_id.map(c.lat).to_numpy(float), m.dest_station_id.map(c.lon).to_numpy(float)
            a = np.sin(np.radians(lat2 - lat1) / 2) ** 2 + np.cos(np.radians(lat1)) * np.cos(np.radians(lat2)) * np.sin(np.radians(lon2 - lon1) / 2) ** 2
            geo = 2 * 6371.0088 * np.arcsin(np.sqrt(a))
            m["distance_km"] = m.distance_km.where(m.distance_km.notna(), geo)
        timed = m[m.time_min.notna() & (m.distance_km > 0)]
        speed = float((timed.distance_km / timed.time_min * 60.0).median())
        miss = m.time_min.isna() & (m.distance_km > 0)
        m.loc[miss, "time_min"] = m.loc[miss, "distance_km"] / speed * 60.0
        m.loc[miss, "time_source"] = "IMPUTED"
    return Network(m[m.time_min.notna()]), m[m.time_min.isna()]


def od_matrices(net: "Network", od: pd.DataFrame) -> tuple[list, np.ndarray, dict]:
    """od: origin_station_id, dest_station_id, day_code, slot_id, demand (positive original passengers of ONE mode, period slots).
    Returns (families [(day, slot)], Q of shape (K, N, N), stats of the stations outside the network)."""
    od = od[od.demand > 0]
    inn = od.origin_station_id.isin(net.ix) & od.dest_station_id.isin(net.ix)
    outside = od[~inn].groupby(["day_code", "slot_id"]).demand.sum().to_dict()
    out = {"od_rows_outside_network": int((~inn).sum()), "od_demand_outside_network": float(od.demand[~inn].sum()), "outside_by_family": outside}
    od = od[inn]
    fam = sorted(od[["day_code", "slot_id"]].drop_duplicates().itertuples(index=False, name=None))
    Q = np.zeros((len(fam), net.n, net.n))
    pos = {f: k for k, f in enumerate(fam)}
    k = np.array([pos[(d, s)] for d, s in zip(od.day_code, od.slot_id)])
    np.add.at(Q, (k, od.origin_station_id.map(net.ix).to_numpy(), od.dest_station_id.map(net.ix).to_numpy()), od.demand.to_numpy())
    return fam, Q, out


def closure_table(net: "Network", fam: list, Q: np.ndarray, dataset_id: str, mode_id: int, outside: dict | None = None, impedance: str = IMPEDANCE_SCHEDULED, tol: float = TOL) -> pd.DataFrame:
    """One row per (directed edge, day, period) with the consequence of closing that edge."""
    D = net.all_pairs()
    fin = np.isfinite(D)
    off = ~np.eye(net.n, dtype=bool)
    valid = fin & off
    rep = np.einsum("kon,on->k", Q, valid.astype(float))
    selfv = np.einsum("kon,on->k", Q, np.eye(net.n))
    unr = np.einsum("kon,on->k", Q, (~fin & off).astype(float))
    rows = []
    for e in range(len(net.w)):
        i, j, w = net.i[e], net.j[e], net.w[e]
        C = (D[:, i][:, None] + w + D[j, :][None, :] <= D + tol) & valid                    # e lies on a shortest path of the OD
        orig = np.where(C.any(axis=1))[0]
        if len(orig):
            Dm = dijkstra(net.csr(drop=e), directed=True, indices=orig)
            Do, Cr, Qr = D[orig], C[orig], Q[:, orig, :]
            with np.errstate(invalid="ignore"):
                delta = Dm - Do
            fin_m = np.isfinite(Dm)
            disc = Cr & ~fin_m
            rer = Cr & fin_m & (delta > tol)
            neg = Cr & fin_m & (delta < -tol)
            dpos = np.where(rer, delta, 0.0)
            with np.errstate(invalid="ignore", divide="ignore"):
                ratio = np.where(rer & (Do > 0), Dm / Do, 0.0)
            through = np.einsum("kon,on->k", Qr, Cr.astype(float))
            thr_rer = Cr & fin_m                                               # uses e and still has a path: includes delta = 0 (the EDIT population)
            v_thr = np.einsum("kon,on->k", Qr, thr_rer.astype(float))
            v_rer = np.einsum("kon,on->k", Qr, rer.astype(float)); v_dis = np.einsum("kon,on->k", Qr, disc.astype(float))
            phl = np.einsum("kon,on->k", Qr, dpos) / 60.0
            ratio_w = np.einsum("kon,on->k", Qr, ratio)
            n_aff = np.einsum("kon,on->k", (Qr > 0).astype(float), (rer | disc).astype(float))
            n_dis = np.einsum("kon,on->k", (Qr > 0).astype(float), disc.astype(float))
            n_neg = int(neg.sum())
            mx = float(dpos.max()) if dpos.size else 0.0
        else:
            z = np.zeros(len(fam)); through = v_thr = v_rer = v_dis = phl = ratio_w = n_aff = n_dis = z; n_neg = 0; mx = 0.0
        for k, (day, slot) in enumerate(fam):
            aff = v_rer[k] + v_dis[k]
            rows.append((dataset_id, CLOSURE_MODEL_VERSION, impedance, mode_id, net.nodes[i], net.nodes[j], day, int(slot), net.time_source[e], float((outside or {}).get((day, slot), 0.0)), rep[k], selfv[k], unr[k],
                         through[k], aff, aff / rep[k] if rep[k] > 0 else None, v_rer[k], v_dis[k], v_dis[k] / rep[k] if rep[k] > 0 else None,
                         v_dis[k] / aff if aff > 0 else None, (phl[k] * 60.0 / v_rer[k]) if v_rer[k] > 0 else None, v_thr[k], (phl[k] * 60.0 / v_thr[k]) if v_thr[k] > 0 else None, phl[k],
                         ratio_w[k] / v_rer[k] if v_rer[k] > 0 else None, mx if v_rer[k] > 0 else None, int(n_aff[k]), int(n_dis[k]), n_neg))
    return pd.DataFrame(rows, columns=CLOSURE_COLS)


def _tree_edges(net: "Network", pred: np.ndarray, eid: dict, o: int) -> dict:
    """{destination: [edge ids of the accepted shortest path o -> destination]} from a predecessor row."""
    paths = {o: []}

    def path(d):
        if d in paths:
            return paths[d]
        stack = []
        x = d
        while x not in paths:
            stack.append(x)
            x = pred[x]
            if x < 0:
                return None
        base = paths[x]
        for y in reversed(stack):
            base = base + [eid[(pred[y], y)]]
            paths[y] = base
        return paths[d]
    for d in range(net.n):
        if d != o and pred[d] >= 0:
            path(d)
    return paths


def historical_edit(net: "Network", fam: list, Q: np.ndarray, walk_kmh: float = 6.0, only_degree_one: bool = False) -> pd.DataFrame:
    """PROVENANCE ONLY. The thesis executable: closing a segment replaces the time of EVERY parallel line of the pair by the walking time 60 * D / walk_kmh (km/h -> minutes)
    and KEEPS it in the graph (the thesis text says 5 km/h and degree-one nodes only; the code uses 6 km/h for every segment). EDIT_e = sum(q * delta) / sum(q) over the ODs whose
    accepted shortest path uses the segment (the accepted path is the predecessor path of Dijkstra over the edges sorted by station id: ties between equal-time paths are therefore
    resolved by that order, as Neo4j resolved them arbitrarily). only_degree_one=True restricts the walking substitution to edges whose origin has out-degree one."""
    D, pred = dijkstra(net.csr(), directed=True, return_predecessors=True)
    eid = {(int(a), int(b)): k for k, (a, b) in enumerate(zip(net.i, net.j))}
    users: dict = {}
    for o in range(net.n):
        for d, p in _tree_edges(net, pred[o], eid, o).items():
            for k in p:
                users.setdefault(k, []).append((o, d))
    outdeg = np.bincount(net.i, minlength=net.n)
    rows = []
    for e in range(len(net.w)):
        if only_degree_one and outdeg[net.i[e]] != 1:
            continue
        ods = users.get(e, [])
        if not ods:
            continue
        w2 = net.w.copy()
        w2[e] = 60.0 * net.dist[e] / walk_kmh
        origins = sorted({o for o, _ in ods})
        Dm = dijkstra(net.csr(w2), directed=True, indices=origins)
        Dr = dijkstra(net.csr(drop=e), directed=True, indices=origins)                  # the same population under a TRUE removal of the segment
        row = {o: r for o, r in zip(origins, Dm)}
        rrow = {o: r for o, r in zip(origins, Dr)}
        oo = np.array([o for o, _ in ods]); dd = np.array([d for _, d in ods])
        delta = np.array([row[o][d] for o, d in ods]) - D[oo, dd]
        dr = np.array([rrow[o][d] for o, d in ods]) - D[oo, dd]
        rer, dis = np.isfinite(dr), ~np.isfinite(dr)
        for k, (day, slot) in enumerate(fam):
            q = Q[k][oo, dd]
            tot = q.sum()
            qr = q[rer].sum()
            rows.append((net.nodes[net.i[e]], net.nodes[net.j[e]], day, int(slot), float(tot), float((q * delta).sum() / tot) if tot > 0 else None, int((q > 0).sum()),
                         float((q[rer] * dr[rer]).sum() / qr) if qr > 0 else None, float(qr), float(q[dis].sum())))
    return pd.DataFrame(rows, columns=["origin_station_id", "dest_station_id", "day_code", "slot_id", "using_od_volume", "edit_min", "n_od",
                                       "edit_removal_min", "using_reroutable_volume", "using_disconnected_volume"])

