# tfl-pipeline

Data pipeline behind the [TfL Railway Network Case Study](https://www.stiburcio.com/cases/tfl).
It turns TfL's NUMBAT passenger-flow workbooks (2019 to 2025) into network indicators for the
London rail network and publishes them as a static, versioned JSON export that the case-study page
reads directly. There is no backend in the data path.

> **What is in this repository.** The pipeline code only: no data, no analysis outputs, no
> reports. It is a code-only extract of a private working repository, published to show how the
> processing is built. The Fabric workspace, lakehouse and storage identifiers have been replaced
> by configuration (see below), so it will not run as it stands.
>
> Its sibling [tfl-railway-analysis](https://github.com/Breno-st/tfl-railway-analysis) holds the
> earlier research code from the MSc thesis.

## Goal

The thesis work behind [tfl-railway-analysis](https://github.com/Breno-st/tfl-railway-analysis)
answered its question for one year of data, with a chain of scripts and a graph database. The goal
here is to carry the same method forward as a repeatable pipeline: add a NUMBAT year, re-run, and
publish new indicators, with checks that tell me when something changed that should not have.

## How I approached it

- **Prove the old results can be reproduced before replacing the old tooling.** The first step
  was a spike that rebuilt the 2019 indicators directly from the NUMBAT workbooks and compared
  them with the Neo4j-based values. Only once they matched, quirks of the old code included, did I
  drop the graph-database step. A pipeline that cannot reproduce its own baseline cannot be trusted
  on a new year.
- **Keep 2019 as a fixed reference.** The 2019 dataset is migrated, not recomputed, and the new
  code must reproduce its outputs. Any change that breaks that needs an explicit decision, not a
  side effect.
- **Put the pipeline in layers.** Raw files, cleaned tables and derived indicators are kept
  apart (see Architecture), so a data problem is caught at the cleaning step and is not
  discovered later in a chart.
- **Make loads repeatable.** Each dataset is loaded on its own and can be re-run safely.
  Rankings are computed in SQL with a fixed tie rule, and guards against duplicated edges sit in
  the load procedures.
- **Publish files, not a service.** The result is a set of versioned static JSON files that the
  page reads directly. There is no backend in the data path, so there is nothing to keep running
  and every published version can be inspected as it was released.
- **Do not fill gaps.** Missing edges, stations or values are reported as missing. They are not
  imputed or set to zero.

## Architecture

The pipeline follows a medallion layout on Microsoft Fabric: a Lakehouse (`transit_lh`) for the
raw and cleaned layers and a Warehouse (`transit_wh`) for the curated layer, with a static JSON
export as the serving layer.

```
 Bronze                    Silver                          Gold                     Serving
 raw NUMBAT workbooks  ->  cleaned, validated tables  ->   edge indicators,      ->  static JSON files
 (Lakehouse Files)         (Lakehouse Delta staging,       backbones, communities    read by the web page
                            then Warehouse dimensions      (Warehouse Fact tables)
                            and line-level loads)
```

| Layer | Where | Built by | Content |
|---|---|---|---|
| Bronze | Lakehouse `Files/raw/numbat/<year>/` | `scripts/upload_numbat.py` | The NUMBAT workbooks exactly as published, one folder per year. Never modified |
| Silver | Lakehouse Delta tables `stg_numbat_*`, then Warehouse `tfl` dimensions and `Fact_LinkLoad` | `ingest_numbat` notebook (`pipeline/numbat.py`), then `usp_load_numbat` | Stations, lines, edges and line-level passenger loads, after data-quality checks and station crosswalk fixes. Each check is logged with a severity |
| Gold | Lakehouse staging `stg_gold_*`, then Warehouse `tfl.Fact_*` | `compute_gold` notebook (`pipeline/gold.py`), then `usp_load_gold` | Edge indicators, Disparity and GloSS backbones, rankings, Louvain and spectral communities, dendrograms, and the corridor, cross-layer and disruption-scenario products |
| Serving | Static website on Azure Blob storage | `export_static` notebook (`pipeline/export.py`), then `scripts/publish_static.py` | One versioned JSON file per plot and selection; the web page reads them directly, with no backend |

Notes on how the layers behave:

- The Lakehouse staging tables are overwritten on every run (one dataset at a time). The durable
  silver and gold tables are the ones loaded into the Warehouse, so the SQL load procedures are
  the step that promotes data from one layer to the next.
- Datasets are keyed by year (`nbt19` to `nbt25`) and each load is idempotent per dataset.
- The 2019 dataset is a frozen legacy migration. It is carried into the current schema and not
  recomputed.

## Code map

| Part | Code |
|---|---|
| Ingest (bronze to silver) | `pipeline/numbat.py`, `ingest_numbat.Notebook` |
| Indicators (silver to gold) | `pipeline/gold.py` and companions, `compute_gold.Notebook` |
| Export (gold to serving) | `pipeline/export.py` and the `export_*.py` modules, `export_static.Notebook` |
| Warehouse | `sql/v2/`: the dataset-keyed `tfl` schema, load procedures and verification queries |
| Tooling | `scripts/` and `geometry/`: upload, remote SQL, publishing, local export, map-geometry builders |
| Running SQL in Fabric | `run_sql.Notebook` |

## Configuration

Deployment identifiers are read from the environment or left as placeholders such as
`<workspace-id>`: `FABRIC_WORKSPACE_ID`, `FABRIC_LAKEHOUSE_ID` and `STATIC_SITE_STORAGE_ACCOUNT`.
Credentials come from the Azure CLI login. Nothing secret is stored in the code.

## What the indicators are for

The indicators describe how the network is organised and how passenger flow is distributed:
which edges matter locally and in absolute terms, how community partitions and backbones compare,
and how flow crosses community boundaries. They identify candidates for further investigation.
They do not, on their own, establish capacity deficiency, overcrowding, latent demand, asset
condition, or any need for investment.

## Data

The NUMBAT data is published by Transport for London and is not included. Check TfL's terms of
use before reusing it.

## Licence

MIT, see `LICENSE`.
