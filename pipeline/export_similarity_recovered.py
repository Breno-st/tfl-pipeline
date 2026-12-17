"""Recovered 2019 single-run community similarity (additive product, schema tfl.similarity-recovered/1; B-01 recovery).

WHY: the frozen `nbt19/community-similarity.json` was built on a 231-station Tube Structure partition (state before the Northern line recovery, 2026-12-01). With the recovered
line-edge dimension the same pipeline code gives the full 268-station Structure partition (`EdgeDistance` of the snapshot). The frozen file cannot be rewritten (publish guard /
FROZEN_ADDITIVE_ENDPOINTS), so the corrected cells are published as a NEW file, `<dataset>/community-similarity-recovered.json`, and the website prefers it when the dataset announces
the `similarity_recovered` flag. The legacy file is not read, changed or removed.

The `cells` are EXACTLY the output of export.community_similarity (same Louvain seed 42, resolution 1, same weights, same cell layout: cells[mode][treatment][year|day|band]); only the
meta is wrapped. Not part of export.requests() / path() / compute(): the frozen 2019 export and the response parity are untouched. No GloSS, no Disparity treatment (ADR-002).
Pure pandas / networkx; the Views come from a warehouse SNAPSHOT (scripts/export_local.load). No Fabric access.
"""
import json

import export

SCHEMA = "tfl.similarity-recovered/1"
SCHEMA_VERSION = 1
PRODUCT = "community-similarity-recovered"
FILE_NAME = "community-similarity-recovered.json"
SUPERSEDES = "community-similarity.json"


def build(v, dataset: str, year: int, days: list[str]) -> dict:
    """{meta, cells}; {} when the dataset has no raw flows, trains or edges (nothing to publish)."""
    cs = export.community_similarity(v, days)
    if not cs:
        return {}
    meta = {"schema": SCHEMA, "schema_version": SCHEMA_VERSION, "product": PRODUCT, "dataset": dataset, "year": int(year), "supersedes": SUPERSEDES,
            "reason": "Spatial Structure partition rebuilt on the recovered line-edge distances (Northern line): every Structure comparison covers the stations of the Demand and Service layers."}
    meta.update(cs["meta"])
    return {"meta": meta, "cells": cs["cells"]}


def dumps(doc: dict) -> str:
    return json.dumps(doc, separators=(",", ":"), ensure_ascii=False, allow_nan=False) + "\n"


def release_entry() -> bool:
    """Additive manifest entry: the boolean `true` (the convention of the other additive file flags)."""
    return True
