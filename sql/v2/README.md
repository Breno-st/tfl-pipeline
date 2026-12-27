# tfl schema — dataset-aware model (Phases 2–5)

Lives in `transit_wh` beside the legacy `dbo` tables. `dbo` is read-only for these scripts and stays
in place until cut-over (Phase 7), so the current site keeps working.

| Script | What it does | Re-run |
|---|---|---|
| `01_schema.sql` | Creates schema `tfl` and all tables (drops/recreates tfl objects only) | wipes tfl |
| `02_seed_reference.sql` | Datasets nbt19–nbt25, day types, frame-day map, 102 slots, modes, KPIs, line codes, 2019 line names | safe |
| `03_migrate_nbt19.sql` | Copies **all** legacy 2019 outputs from dbo into tfl (keys translated, values untouched) | safe (deletes nbt19 first) |
| `04_views.sql` | `tfl.vw_*` with the legacy view shapes + `dataset_id` | safe |
| `05_verify_nbt19.sql` | Read-only parity check: counts and `EXCEPT` both ways vs dbo | read-only |
| `06_ingest_objects.sql` | `tfl.Fact_LinkLoad` (raw line-level passengers) + `tfl.usp_load_numbat @dataset_id` | safe |
| `07_load_2020_2025.sql` | `EXEC tfl.usp_load_numbat` for nbt20–nbt25 + check query | safe |
| `08_gold_objects.sql` | `tfl.usp_load_gold @dataset_id` (edge KPIs, line edges, rankings with DENSE_RANK, communities) | safe |
| `09_load_gold_2020_2025.sql` | `EXEC tfl.usp_load_gold` for nbt20–nbt25 + check queries | safe |
| `13_service_nbt19.sql` | Service perspective (2019): registers kpi 7 and `tfl.usp_load_service_nbt19` (loads only `kpi_id = 7` rows from `stg_s19_*`), `usp_remove_service_nbt19`. Flow: `scripts/build_freq19.py --out service19` → `upload_numbat.py --only service19/link_freq_nbt19.parquet` → `compute_gold mode=service19` → this procedure | additive, idempotent |
| `15_disparity_outgoing.sql` | outgoing Disparity of Demand (kpi 4) and Service (kpi 7): table `tfl.Fact_EdgeDisparity` (versioned by `product_version`, a separate object: the legacy `Fact_EdgeRanking.alpha` / `alpha_rnk` stay legacy and are NULL in current generation), view `vw_EdgeDisparity`, `tfl.usp_load_disparity @dataset_id, @product_version` (contract and NULL-safe rank checks). Flow: `compute_gold mode=disparity` / `disparity19` -> `stg_disp_edge_disparity`. 08, 13 and 14 now rank a NULL alpha as NULL (SQL Server sorts NULL first). |
| `16_crosslayer.sql` | cross-layer analytics of Structure, Demand and Service: `tfl.Fact_CrossLayerAlignment` (Raw and outgoing-v1 Disparity Kendall tau-b, Structure/Demand/Service NMI with companion diagnostics), `tfl.Fact_CommunityLeakage` (Demand-weighted boundary leakage), `tfl.Fact_EdgeRankGap` (edge-level rank gaps), `tfl.usp_load_crosslayer @dataset_id, @product_version`. Additive; read-only on every source. Flow: `compute_gold mode=crosslayer` -> `stg_cl_*`. |
| `18_northern_line_edge_nbt19.sql` | Later Northern line data recovery (nbt19, additive, idempotent): `tfl.usp_load_northern_line_edge_nbt19 @expected_rows` (102 `NOR` rows into `Fact_LineEdge` and the 94 NULL `Dim_EdgeDataset` distances / `line_codes`), `tfl.usp_reload_structure_communities_nbt19` (replaces ONLY the Structure kpi 6 community rows of nbt19, previous rows kept once in `tfl.Bak_nbt19_NorthernFix_*`). Flow: `upload_numbat.py --only dimensions/dim_line_edge.parquet`, `compute_gold mode=line_edge19` -> `stg_ne_line_edge`, then `mode=communities19` -> `stg_c19_*`. Never rewrites frozen legacy values, Demand/Service partitions or `dbo`. |
| `19_gloss_rank_policy_b_validation.sql` | ISOLATED validation of the GloSS policy B rank (schema `val_pb`, `val_pb.usp_load_ranking_validation`; reads only `stg_valpb_ranking`, never `tfl.*`). Renumbered from 18 (2026-12-04; 18 is the Northern line script). Not a production script | validation only |
| `19b_gloss_rank_policy_b_verify.sql` | Read-only checks of the `val_pb` validation (SELECT only) | read-only |
| `20_gloss_rank_reload.sql` | GloSS RANKING-ONLY reload of `tfl.Fact_EdgeRanking` (nbt20-nbt25): `tfl.vw_GlossRankStage` (view over `stg_gold_ranking` and `stg_svc_ranking` kpi 7), `tfl.usp_reload_gloss_rank @dataset_id, @expected_rows` (backs up the dataset once into `tfl.Bak_gloss_EdgeRanking`, verifies it, updates ONLY `gloss_alpha` and `gloss_alpha_rnk` in one transaction, refuses nbt19 / other datasets / missing, duplicate or differently sized staging / changed inputs), `tfl.usp_restore_gloss_rank @dataset_id`. Flow: `compute_gold gloss_rank_policy=True` (and `mode=service`) -> confirm staged counts through the SQL endpoint -> EXEC per dataset. NOT deployed; needs the owner's production authorisation | replaces the GloSS columns only; restorable |
| `20b_gloss_rank_reload_validation.sql` | Isolated twin of 20 in schema `val_rl` (copy of the stored rows, warehouse-local stage, test log); its procedures are DERIVED from 20 by `scripts/test_gloss_rank_reload_contract.py --write`. Never touches `tfl.*` | validation only |
| `17_disruption.sql` | corridor indicators and edge-closure consequence: `tfl.Fact_CorridorIndicator` (passengers per scheduled train proxy, passenger-km per hour, scheduled speed), `tfl.Fact_EdgeDisruptionConsequence` (closure-v1: affected / disconnected volume, mean additional time, passenger-hours lost, disconnected-demand share, detour ratio; nbt19 only), `tfl.usp_load_corridor @dataset_id`, `tfl.usp_load_disruption @dataset_id, @model_version`. Additive; read-only on every source. Flow: `compute_gold mode=corridor` / `disruption` -> `stg_cor_corridor` / `stg_dis_consequence`. |
| `14_service_2020_2025.sql` | Service perspective (2020+): `tfl.usp_load_service @dataset_id` (loads only `kpi_id = 7` rows from `stg_svc_*`), `usp_remove_service`. Flow: `scripts/build_freq.py --out service` → `upload_numbat.py` → `compute_gold mode=service` → this procedure | additive, idempotent |
| `11_recompute_communities_nbt19.sql` | `tfl.usp_reload_communities_nbt19` (replaces the migrated 2019 communities with the seed-42 recomputation from `stg_c19_*`, backing up to `tfl.Bak_nbt19_*`) and `usp_restore_communities_nbt19` | replaces nbt19 communities only |

## Ingestion 2020+ (Phase 3)

1. `python scripts/upload_numbat.py` — workbooks, Oasis, `reference/station_nlc_2019.csv` and
   `pipeline/numbat.py` → transit_lh Files (re-run after editing the module).
2. `python scripts/fabric_notebook.py deploy ingest_numbat` then
   `python scripts/fabric_notebook.py run ingest_numbat years=2020,2021,2022,2023,2024,2025`
   → `transit_lh.dbo.stg_numbat_*` + `Files/logs/ingest_numbat.log` (`scripts/read_lake_file.py`).
3. `07_load_2020_2025.sql` in the warehouse. The procedure refuses nbt19 (frozen) and any dataset
   whose staging DQ has an error.

Station identity: `(NLC, mode)` → NaPTAN via `reference/station_nlc_2019.csv` (the legacy per-mode
OD files; 424 stations, 1:1). Stations that appear later get the Oasis primary NaPTAN (or
`MNLC<n>-LU|LO|DLR` when Oasis has none) and Oasis coordinates. Station activity = NUMBAT complex
entries/exits assigned to each mode's station at that NLC (period and QHR). Crosswalk corrections from 2020
(`numbat.py` `XWALK_DROP` / `LINE_PLATFORM`): NLC 781 is Heathrow T4 LU, not Monument (legacy OD-file
mislabel, 2019 had no Heathrow T4); District and Circle/H&C links at the Bank & Monument complex (513)
use Monument, the complex counts stay on Bank. Oasis coordinate errors are corrected in `COORD_FIX` (Nine Elms and
Battersea Power Station have a flipped longitude sign in Oasis); DQ check `new_station_coords`
(error) blocks a load when an edge touching a new station is longer than 6 km.

Map geometry for edges that exist only from 2020 (Nine Elms, Battersea Power Station, Barking Riverside,
Heathrow T4, Westferry → Canary Wharf, Metropolitan fast links, …): `geometry/build_added_edges.py`
routes them along current OSM rail ways → `geometry/rail_edges_added.geojson` +
`station_dots_added.geojson` (same properties as the bt-fnt assets, plus first/last dataset), checked
visually in `geometry/added_edges.png`. Merged into the frontend per dataset in Phase 6. Raw link loads are kept
per NUMBAT link; edge KPIs (sum over lines, normalisation) are Phase 4.

## Gold layer 2020+ (Phase 4)

1. `python scripts/upload_numbat.py --only code/gold_base.py` and `--only code/gold.py` (after editing `pipeline/gold_base.py` or `pipeline/gold.py`).
2. `python scripts/fabric_notebook.py run compute_gold datasets=nbt20,nbt21,nbt22,nbt23,nbt24,nbt25`
   (~5 min) → `transit_lh.dbo.stg_gold_*` + `Files/logs/compute_gold.log`.
3. `09_load_gold_2020_2025.sql` in the warehouse (refuses nbt19 and datasets not ingested).

`pipeline/gold_base.py` holds the warehouse-shaped KPI rows (edge KPIs, service KPIs, input mapping); `pipeline/gold.py` re-exports it and still carries the backbone and community algorithms, whose maintained home is the analysis repository (`tfl_analysis`). Both run locally too (`python scripts/gold_local.py 2020`).
Outputs per dataset, same shapes as 2019:
- `Fact_EdgeKpi`: traffic and traffic_distances per (day, period), min-max normalised per
  (mode, day, period), every edge in every slice; traffic per QHR = raw passengers (> 0 only).
  Traffic = sum over all lines serving the directed pair.
- `Fact_EdgeRanking`: Disparity + GloSS per (mode, kpi, day, slot) slice; weights = normalised value
  (periods), passengers (QHR), km (distance; `norm_weight` = min-max per mode). Every edge ranked.
- `Fact_Community` / `Fact_StationCommunity`: Louvain (seed 42) and Spectral Coarse-Graining on
  traffic per (day, period), traffic aggregate (sum of the period slices) and 1/distance;
  `Fact_CommunityDendrogram` for Louvain. Graphs are built in sorted order → repeatable runs.
- `Fact_LineEdge`: lines serving each directed pair (from `Fact_LinkLoad`) + distance.

`python scripts/fabric_notebook.py run compute_gold mode=parity datasets=nbt19` re-runs the
algorithms on the migrated 2019 inputs (report only, Verified 2026-10-29):
Disparity and GloSS α identical to the migrated values on all 321,032 period + QHR rows (≤ 1e-15).
(Superseded 2026-11-09: the 2019 communities were then recomputed with seed 42, see `11_…sql`.)
Louvain NMI vs 2019 per slice: mean 0.91–0.97 (min 0.87); shuffling only the node order of the same
graph gives the same spread (2020: mean 0.87–0.97, min 0.78) — Louvain is order-dependent, not a
port defect.

## Static export (Phase 5)

`pipeline/export.py` ports every bt-bck TfL endpoint (`bt-bck/app/routers/tfl.py`) onto pandas frames
shaped like the `tfl.vw_*` views, one dataset at a time; the files have the exact JSON shapes the
frontend already reads. Layout and the request list (`export.requests`) are documented in the module.

1. `python scripts/upload_numbat.py --only code/export.py` (after editing the module).
2. `python scripts/fabric_notebook.py run export_static datasets=nbt19,...` (~3 min per dataset)
   → `Files/export/v2/<dataset>/…`, `<dataset>/meta.json`, `Files/export/v2/manifest.json`.
3. `python scripts/publish_static.py` → Storage static website `tfl/v2/<version>/…` (gzip, immutable),
   then `tfl/v2/manifest.json` (5 min cache) is swapped last.

Local loop: `export_static mode=snapshot datasets=nbt19` → `scripts/lake_download.py export_src/nbt19 <dir>`
→ `scripts/export_local.py <dir> --parity ../bt-bck/regression/baseline_2019` (or `--out <dir>`).

Verified 2026-10-29: the nbt19 export reproduces **all 754 golden-baseline responses** (floats to 10
significant digits, row order ignored where the legacy SQL had no ORDER BY). Legacy quirks kept for
every dataset unless noted: `timeseries` lists the QHR slots after the 6 periods; `edge-ranking`
mixes period and QHR rows; `backbone` returns all modes. 2019 only: `community-nmi-vs-infra` mixes
Louvain and Spectral partitions (the legacy query had no method filter); 2020+ use Louvain only.

## Running SQL

Run from `bt-bck/` with its venv (uses your `az login`; refuses to write to dbo):

```
.venv/Scripts/python.exe ../tfl-fabric/scripts/wh_run_sql.py ../tfl-fabric/sql/v2/01_schema.sql ../tfl-fabric/sql/v2/02_seed_reference.sql ../tfl-fabric/sql/v2/03_migrate_nbt19.sql ../tfl-fabric/sql/v2/04_views.sql
.venv/Scripts/python.exe ../tfl-fabric/scripts/wh_run_sql.py ../tfl-fabric/sql/v2/05_verify_nbt19.sql
```

When port 1433 is blocked locally, run the same scripts inside Fabric (same guards; from
`tfl-fabric/` with its venv): `python scripts/run_sql_remote.py sql/v2/09_load_gold_2020_2025.sql`
or `python scripts/run_sql_remote.py -q "SELECT ..."` (uploads to Files/sql/, runs `run_sql.Notebook`,
prints `Files/logs/run_sql.log`).

## Keys

- `dataset_id` — `nbt19` … `nbt25` (`tfl.Dim_Dataset`; `has_operations`, `is_frozen` = 2019 only).
- `day_code` — native NUMBAT day type: MTT/FRI/SAT/SUN ≤ 2021, MON/TWT/FRI/SAT/SUN ≥ 2022;
  NULL = all days. `tfl.Map_FrameDay` gives the cross-year frame (MTT → MON and TWT).
- `slot_id` — `tfl.Dim_Slot`: periods 1–6 (Morning…Late), quarter-hours 101–196 (101 = 05:00,
  `in_operating_day` = first 78). NULL = time-invariant (distance, aggregate communities).
- `station_id` — NaPTAN stop id per mode (same ids the frontend and geometry use). `mnlc`/`masc`
  are attributes filled by ingestion. 2019 stations keep the legacy coordinates (`coord_source`).
- Edges — natural key (dataset_id, mode_id, origin_station_id, dest_station_id); no surrogate ids.
- Lines — NUMBAT line code (`tfl.Dim_Line`); names per dataset in `tfl.Dim_LineName`.
  `LO` = the legacy 2019 single Overground line.

## Legacy → tfl

| dbo | tfl |
|---|---|
| Dim_Time (positional time_id) | Dim_Slot + day_code (`Map_LegacyTime`) |
| Dim_Station (row-number id) | Dim_Station keyed by NaPTAN (`Map_LegacyStation`) + Bridge_DatasetStation |
| Dim_Edge | Dim_EdgeDataset (+ distance_km, line_codes) |
| Dim_Line / Dim_Line_Edge | Dim_Line, Dim_LineName / Fact_LineEdge |
| Fact_EdgeActivity | Fact_EdgeKpi |
| Fact_EdgeRanking | Fact_EdgeRanking |
| Fact_StationActivity, Fact_OD_Demand | same names |
| Dim_Community | Fact_Community |
| Fact_StationCommunity, Fact_CommunityDendrogram | same names (dendrogram kpi text → kpi_id) |
| — | Fact_DQ (ingestion data-quality findings) |

## Verified 2026-10-28

All objects identical to dbo for nbt19 (row counts equal, 0 rows only-legacy, 0 rows only-new):
vw_EdgeRankings 388,720 · vw_EdgeActivity 417,858 · vw_StationActivity 144,758 ·
vw_StationCommunity 21,910 · vw_CommunityDendrogram 738 · vw_DistanceRankingsUndirected 460 ·
Fact_OD_Demand 1,420,224 · Dim_Line_Edge 926 · Dim_Edge 932 · Dim_Community 8,407.
Re-running 03 leaves counts and parity unchanged (idempotent).

Known legacy gap, CORRECTED 2026-12-01: the missing Northern line rows (old `10_edge_dim` bug) are loaded additively by `18_northern_line_edge_nbt19.sql`; `dbo.Dim_Line_Edge` stays at 926 (read-only history) and `03` must NOT be re-run to obtain them.
`Fact_Edge_Journey_Est_Load` was empty and is not migrated.
