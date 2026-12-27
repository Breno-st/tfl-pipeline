# tfl-pipeline

The data pipeline behind the [TfL Railway Network Case Study](https://www.stiburcio.com/cases/tfl).
It collects TfL data (the Unified REST API and the NUMBAT passenger-flow workbooks, 2019 to 2025),
lands it as raw files, cleans it into validated tables, models it as a star schema in a warehouse,
and serves business-ready views that the analysis and the visualisation read.

This repository is the **data-engineering** half of the project. The network science (Disparity and
GloSS backbones, Louvain communities, similarity measures, cross-layer, corridor and disruption
indicators) and the charts live in the sibling repository
[tfl-railway-analysis](https://github.com/Breno-st/tfl-railway-analysis). The boundary is the gold
layer: this repository produces it and documents it, the analysis repository reads it.

> **What is in this repository.** Pipeline code only: no data and no outputs. Fabric workspace,
> lakehouse and storage identifiers are placeholders (see Configuration), so it will not run as it
> stands.

## Pipeline layout

```
 SOURCES                  BRONZE                    SILVER                         GOLD (star schema)             SERVING
 TfL Unified API   ──►   Files/raw/tfl_api/   ──►  Files/tfl_api/*.parquet   ┐
 (REST, JSON)             validated JSON,           typed tables               │
                          checksums, quarantine                                ├──►  Warehouse  tfl.*        ──►  vw_* views ──► analysis,
 NUMBAT workbooks  ──►   Files/raw/numbat/     ──►  Delta  stg_numbat_*   ──►  ┘     Dim_* / Fact_*               visualisation,
 (Excel files)            <year>/ as published      (cleaned, DQ-checked)             (loaded per dataset)          static JSON
```

| Stage | Where | Built by |
|---|---|---|
| 1 Collect | REST API and Excel files | `collection/`, `scripts/upload_numbat.py` |
| 2 Bronze | Lakehouse `Files/raw/...` | the same steps; files are never modified |
| 3 Silver | Lakehouse Delta `stg_numbat_*`, then Warehouse dimensions and `Fact_LinkLoad` | `ingest_numbat` notebook, `usp_load_numbat` |
| 4 Gold | Warehouse `tfl.Fact_*`, `tfl.vw_*` | `compute_gold` notebook, `usp_load_gold` and the other `usp_load_*` |
| 5 Serving | Static JSON on Azure Blob storage | `export_static` notebook, `scripts/publish_static.py` |

## Design principles

- **Layers keep problems visible.** Raw files, cleaned tables and derived indicators are kept
  apart, so a data problem is caught at the cleaning step and not later in a chart.
- **Loads are repeatable.** Each dataset is loaded on its own and can be re-run safely. Rankings
  are computed in SQL with a fixed tie rule, and guards against duplicated edges sit in the load
  procedures.
- **Keep 2019 as a fixed reference.** The 2019 dataset is migrated, not recomputed, and new code
  must reproduce its outputs. A change that breaks that needs an explicit decision, not a side
  effect. The pipeline was first proven by rebuilding the 2019 indicators from the workbooks and
  comparing them with the earlier graph-database values.
- **Publish files, not a service.** The result is a set of versioned static JSON files that the page
  reads directly: nothing to keep running, and every released version can be inspected as it was.
- **Do not fill gaps.** Missing edges, stations or values are reported as missing. They are not
  imputed or set to zero.

## 1. Data collection

### From the TfL Unified API (`collection/`)

Stops, lines, route sequences and timetables come from the REST API. Each response is checked
before it is kept:

```
stop_points  ->  lines  ->  route_sequences  ->  timetables      (each dataset's keys come from the one before)
```

- **Endpoints** (`endpoints.py`) return the payload as received. The client (`client.py`) retries
  timeouts and HTTP 429 and 5xx, and spaces requests out.
- **Validation** (`models.py`, pydantic) rejects a payload as corrupt when coordinates fall outside
  the network, interval ids are unknown or required fields are missing. One bad item fails the
  whole payload, so nothing is trimmed silently.
- **Decorators** (`decorators.py`) carry the cross-cutting parts: `retry`, `throttle`, `log_call`,
  `validated`, `non_empty`; `orchestration.py` adds `stage`.
- **Reprocessing.** Every key has a status in `manifest.json`: `ok`, `corrupt`, `missing` or
  `failed`, with attempts and a SHA-256. `python -m collection reprocess` retries only the keys
  that are not `ok`; a bronze file whose checksum changed counts as corrupt.
- **Known gap.** TfL answers HTTP 404 for stop pairs it publishes no timetable for. In the data
  collected so far that is every pair on the Elizabeth line and the London Overground lines (their
  stops use `910G...` rail identifiers), about a quarter of all pairs. They are recorded as gaps,
  not filled.

### From NUMBAT workbooks

NUMBAT is TfL's published passenger-flow model output, one Excel workbook per mode and year. They
are not delivered by an API, so `scripts/upload_numbat.py` copies them to the lakehouse as
published (and skips files already uploaded with the same size). The next stage reads them.

## 2. Bronze: raw landing

Bronze holds what was received, exactly as received. Nothing in it is edited or deleted.

| Source | Path (Lakehouse) | Format | Integrity |
|---|---|---|---|
| NUMBAT | `Files/raw/numbat/<year>/NBT*_Outputs.xlsx`, plus `Files/raw/numbat/reference/` | Excel as published | file size check on upload |
| TfL API | `Files/raw/tfl_api/<dataset>/<key>.json` | JSON payload, kept only after validation | SHA-256 per file in `manifest.json` |
| TfL API rejects | `Files/raw/tfl_api/_quarantine/` | JSON plus the reason | n/a |

**Schemas.** The TfL API payload shapes are the pydantic models in `collection/models.py`
(`StopPoint`, `Line`, `RouteSequence`, `Timetable`), which also hold the validation bounds
(latitude 50.9 to 52.0, longitude -1.2 to 0.8, service hours up to 30 for services after midnight).
The NUMBAT workbook layout (sheets, band names, link codes such as `ACTu_DIS_EB>CHPu_DIS_EB@DIS`)
is read by `pipeline/numbat.py`.

## 3. Silver: cleaned, validated, transactional

**Transformation.** `pipeline/numbat.py` (run by `ingest_numbat.Notebook`) turns a workbook into
tidy tables and runs data-quality checks, each logged with a severity (error, warning or info):
day types present, timeband totals against the quarter-hour sums, unknown line codes, unresolved
station codes, stations without counts, stations without coordinates. The TfL API step writes typed
parquet (`Files/tfl_api/*.parquet`: `stop_points`, `lines`, `route_sequences`,
`timetable_times`, `timetable_schedules`).

**Lakehouse (Delta, ACID).** The staging tables are Delta tables, so every write is an atomic,
versioned transaction:

| Table | Content |
|---|---|
| `stg_numbat_stations`, `stg_numbat_line_names`, `stg_numbat_edges` | stations, line names and directed edges of one dataset |
| `stg_numbat_link_loads` | passengers per NUMBAT link, day type and slot (line level) |
| `stg_numbat_station_activity` | station entries and exits |
| `stg_numbat_dq` | the data-quality findings of the run |

Staging is overwritten one dataset at a time.

**Warehouse load (`usp_load_numbat`, `sql/v2/06_ingest_objects.sql`).** Before it loads, the
procedure refuses an unknown dataset, a frozen one, a dataset missing from staging, and a dataset
whose staging has data-quality errors. It then replaces that dataset's rows (delete and insert per
`dataset_id`), so a re-run gives the same result and other datasets are untouched. The dimensions
and facts it fills (`Dim_Station`, `Dim_Line`, `Dim_EdgeDataset`, `Fact_LinkLoad`,
`Fact_StationActivity`, `Fact_DQ`) are the silver fact and dimension tables. The procedure does not
wrap the steps in one explicit transaction; idempotent re-runs are what keep a failed load safe.

## 4. Gold: the star schema

Everything is keyed by `dataset_id` (`nbt19` to `nbt25`), the native `day_code` and a `slot_id`
(six periods, 1 to 6, or 96 quarter-hours, 101 to 196). The 2019 dataset is frozen: migrated from
the earlier pipeline and never recomputed.

**Dimensions**

| Table | Grain / content |
|---|---|
| `Dim_Dataset` | one row per NUMBAT year; `is_frozen`, `has_operations` |
| `Dim_DayType`, `Map_FrameDay`, `Bridge_DatasetDay` | day types and the cross-year day frame |
| `Dim_Slot` | six periods and 96 quarter-hours with start and end minutes |
| `Dim_Mode`, `Dim_KPI`, `Dim_Line`, `Dim_LineName` | mode, indicator, line code and per-year line names |
| `Dim_Station`, `Bridge_DatasetStation` | station by NaPTAN id per mode; stations in scope per dataset |
| `Dim_EdgeDataset` | directed station-to-station edge per dataset with distance in km |

**Facts**

| Table | Grain |
|---|---|
| `Fact_LinkLoad` | dataset, link, line, day type, slot: passengers (the line-level base) |
| `Fact_StationActivity` | dataset, station, day type, slot: entries, exits |
| `Fact_OD_Demand` | dataset, origin, destination, day type, slot (2019 only) |
| `Fact_LineEdge` | dataset, edge, line: distance, scheduled time, speed |
| `Fact_EdgeKpi` | dataset, directed edge, day type, slot, indicator: value (traffic, traffic x distance, service) |
| `Fact_DQ` | dataset, check: severity and detail |

`Fact_EdgeKpi` is computed in `pipeline/gold_base.py`: traffic is the passengers summed over every
line serving the directed pair, normalised per (dataset, mode, day, period); quarter-hours keep
raw passengers. Every edge appears in every slice, with zero when nothing runs.

**Analytical facts.** The tables below are loaded here but produced by the analysis repository's
algorithms, which read the facts above: `Fact_EdgeRanking`, `Fact_EdgeDisparity`,
`Fact_EdgeRankGap`, `Fact_Community`, `Fact_StationCommunity`, `Fact_CommunityDendrogram`,
`Fact_CommunityLeakage`, `Fact_Assortativity`, `Fact_CrossLayerAlignment`,
`Fact_CorridorIndicator`, `Fact_EdgeDisruptionConsequence`. Ranks are computed in SQL with
`DENSE_RANK` and a fixed tie rule.

**Business views (the consumer contract)**

| View | Use |
|---|---|
| `vw_EdgeActivity` | indicator value per directed edge, day and period, with names and coordinates |
| `vw_EdgeRankings` | backbone significance and rank per edge, indicator, day and period |
| `vw_EdgeDisparity` | the outgoing Disparity product per edge |
| `vw_DistanceRankingsUndirected` | distance rankings with the two directions of a pair merged |
| `vw_StationActivity` | station entries and exits per day and period |
| `vw_StationCommunity` | community of each station per mode, indicator and period |
| `vw_CommunityDendrogram` | merge sequence of the community hierarchy |

The views use readable day and period codes (`mtt`, `AM Peak`, `0500-0515`) and `all` for
time-invariant values. They are what the analysis and the visualisation extract from.

## 5. Orchestration

| Step | Item | Trigger today |
|---|---|---|
| Collect TfL API | `collect_tfl_api.Notebook` or `python -m collection run` | manual; schedule declared in code, **off** |
| Upload NUMBAT | `scripts/upload_numbat.py` | manual |
| Ingest to silver | `ingest_numbat.Notebook`, then `usp_load_numbat` through `run_sql.Notebook` | manual |
| Compute gold | `compute_gold.Notebook` (modes per KPI family), then `usp_load_gold` and the other `usp_load_*` | manual |
| Serve | `export_static.Notebook`, then `scripts/publish_static.py` (versioned upload, rollback) | manual |

**TfL API stages** (`collection/orchestration.py`), run in this order by `python -m collection run`:
`collect`, `reprocess`, `quality_gate`, `publish`. The gate allows no gaps in stops, lines and
route sequences and up to 35% of timetable pairs missing; a failed gate publishes nothing and the
run exits with code 3 (2 means credentials were rejected). `Schedule` declares the intended run
(Mondays 05:00, Europe/London) and is off by default: `python -m collection run --scheduled` does
nothing, and makes no API request, until `TFL_SCHEDULE_ENABLED=true`. The Fabric pipeline trigger
itself is created in the workspace, not in this repository, so nothing runs on a timer.

## Running and configuration

```bash
export TFL_APP_ID=...      # your TfL application id
export TFL_APP_KEY=...     # your TfL application key (the API returns HTTP 403 without a client key)
python -m collection run
python -m unittest discover -s tests      # canned payloads, no API calls
```

Deployment identifiers are read from the environment or left as placeholders such as
`<workspace-id>`: `FABRIC_WORKSPACE_ID`, `FABRIC_LAKEHOUSE_ID`, `STATIC_SITE_STORAGE_ACCOUNT`. For
the collection step set `TFL_BRONZE_DIR` and `TFL_SILVER_DIR` (defaults: `data/raw/tfl_api` and
`data/tfl_api`). Credentials come from the Azure CLI login. Nothing secret is stored in the code.

## Repository map

| Path | Content |
|---|---|
| `collection/`, `tests/` | REST API collection, validation, reprocessing, orchestration and its tests |
| `pipeline/numbat.py` | NUMBAT ingestion and data-quality checks |
| `pipeline/gold_base.py` | edge and service KPIs, input mapping |
| `sql/v2/` | the `tfl` schema, load procedures, views and verification queries |
| `*.Notebook`, `transit_lh.Lakehouse`, `transit_wh.Warehouse` | Fabric items (the `name.ItemType` folders are required by Git integration and must not be renamed) |
| `scripts/` | upload, remote SQL, publishing, warehouse inspection |

## Status and limits

- The silver step for TfL API data has no notebook or load procedure yet, so nothing downstream
  reads those parquet tables.
- A key that is `ok` is never fetched again; a new snapshot means new bronze and silver folders.
- `collect_tfl_api.Notebook` mirrors the existing notebooks but has not been run in Fabric.
- The backbone and community algorithms still run from `pipeline/gold.py` inside `compute_gold`;
  their maintained copy is `tfl_analysis` in the analysis repository, and the notebooks will call
  it once it is deployed to the lakehouse. Until then the two copies are kept identical.

## Data

The NUMBAT and TfL API data are published by Transport for London and are not included. Check TfL's
terms of use before reusing them. The indicators describe how flow is distributed over the
network; on their own they do not establish capacity deficiency, overcrowding or any need for
investment.

## Licence

MIT, see `LICENSE`.
