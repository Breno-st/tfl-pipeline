-- ============================================================
-- 03_migrate_nbt19.sql — copy ALL legacy 2019 outputs from dbo into the tfl model, as-is.
--
-- 2019 is frozen legacy (decision 2026-10-27): no value is recomputed here, only keys change:
--   dbo time_id (positional)      → day_code + slot_id      (tfl.Map_LegacyTime)
--   dbo station_id (row number)   → NaPTAN station_id       (tfl.Map_LegacyStation)
--   dbo line_id / legacy names    → NUMBAT line_code
-- Reads dbo only; writes tfl only. Idempotent: every block deletes dataset 'nbt19' first.
-- Run after 01_schema.sql and 02_seed_reference.sql; verify with 05_verify_nbt19.sql.
-- ============================================================

-- ── Key maps ────────────────────────────────────────────────
DELETE FROM tfl.Map_LegacyTime;
INSERT INTO tfl.Map_LegacyTime (legacy_time_id, day_code, slot_id)
SELECT t.time_id, UPPER(t.day), s.slot_id
FROM dbo.Dim_Time t
JOIN tfl.Dim_Slot s ON s.granularity = t.granularity AND s.code = t.[interval];
-- expected 408 (= dbo.Dim_Time); fewer means an unmapped slot label

DELETE FROM tfl.Map_LegacyStation;
INSERT INTO tfl.Map_LegacyStation (legacy_station_id, station_id)
SELECT station_id, naptanid FROM dbo.Dim_Station;

-- ── Stations ────────────────────────────────────────────────
-- 2019 stations keep the legacy (TfL API) coordinates — distance parity, see the Phase 1 report.
DELETE FROM tfl.Dim_Station WHERE coord_source = 'legacy_api';
INSERT INTO tfl.Dim_Station (station_id, mode_id, name, lat, lon, mnlc, masc, coord_source)
SELECT s.naptanid, m.mode_id, s.name, s.lat, s.lon, NULL, NULL, 'legacy_api'
FROM dbo.Dim_Station s
JOIN dbo.Dim_Mode m ON m.mode = s.modes;

DELETE FROM tfl.Bridge_DatasetStation WHERE dataset_id = 'nbt19';
INSERT INTO tfl.Bridge_DatasetStation (dataset_id, station_id)
SELECT 'nbt19', naptanid FROM dbo.Dim_Station;

-- ── Lines and edges ─────────────────────────────────────────
DELETE FROM tfl.Fact_LineEdge WHERE dataset_id = 'nbt19';
INSERT INTO tfl.Fact_LineEdge (dataset_id, mode_id, origin_station_id, dest_station_id, line_code,
                               direction, distance_km, time_min, speed_kmh)
SELECT 'nbt19', l.mode_id, so.station_id, sd.station_id, lc.line_code,
       NULLIF(le.direction, ''), le.distance, le.[time], le.speed
FROM dbo.Dim_Line_Edge le
JOIN dbo.Dim_Line l              ON l.line_id = le.line_id
JOIN (VALUES ('H_circle', 'HAM'), ('Waterloo_city', 'WAC'), ('bakerloo', 'BAK'), ('central', 'CEN'),
             ('district', 'DIS'), ('dlr', 'DLR'), ('jubilee', 'JUB'), ('metropolitan', 'MET'),
             ('north', 'NOR'), ('overground', 'LO'), ('piccadilly', 'PIC'), ('victoria', 'VIC')) lc(legacy_name, line_code)
                                 ON lc.legacy_name = l.line_name
JOIN tfl.Map_LegacyStation so    ON so.legacy_station_id = le.origin_station_id
JOIN tfl.Map_LegacyStation sd    ON sd.legacy_station_id = le.dest_station_id;
-- expected 926 (= dbo.Dim_Line_Edge) while dbo.Dim_Line_Edge is the pre-recovery load; 1,028 once the corrected dim_line_edge.parquet (102 Northern rows) is staged in dbo.
-- The Northern line was lost to a converter defect (10_edge_dim looked for north.txt, the script is northen.txt), fixed after review note 4; the already-migrated warehouse was corrected
-- additively by sql/v2/18_northern_line_edge_nbt19.sql. This script is NOT re-run for that: it rewrites every frozen nbt19 table.

DELETE FROM tfl.Dim_EdgeDataset WHERE dataset_id = 'nbt19';
INSERT INTO tfl.Dim_EdgeDataset (dataset_id, mode_id, origin_station_id, dest_station_id, distance_km, line_codes)
SELECT 'nbt19', e.mode_id, so.station_id, sd.station_id, le.distance_km, le.line_codes
FROM dbo.Dim_Edge e
JOIN tfl.Map_LegacyStation so ON so.legacy_station_id = e.origin_station_id
JOIN tfl.Map_LegacyStation sd ON sd.legacy_station_id = e.dest_station_id
LEFT JOIN (
    SELECT mode_id, origin_station_id, dest_station_id,
           MAX(distance_km) AS distance_km,
           STRING_AGG(line_code, ',') WITHIN GROUP (ORDER BY line_code) AS line_codes
    FROM tfl.Fact_LineEdge
    WHERE dataset_id = 'nbt19'
    GROUP BY mode_id, origin_station_id, dest_station_id
) le ON le.mode_id = e.mode_id AND le.origin_station_id = so.station_id AND le.dest_station_id = sd.station_id;
-- expected 932 (= dbo.Dim_Edge)

-- ── Edge facts ──────────────────────────────────────────────
DELETE FROM tfl.Fact_EdgeKpi WHERE dataset_id = 'nbt19';
INSERT INTO tfl.Fact_EdgeKpi (dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, value)
SELECT 'nbt19', f.mode_id, so.station_id, sd.station_id, t.day_code, t.slot_id, f.kpi_id, f.value
FROM dbo.Fact_EdgeActivity f
JOIN tfl.Map_LegacyStation so ON so.legacy_station_id = f.origin_station_id
JOIN tfl.Map_LegacyStation sd ON sd.legacy_station_id = f.dest_station_id
LEFT JOIN tfl.Map_LegacyTime t ON t.legacy_time_id = f.time_id;

DELETE FROM tfl.Fact_EdgeRanking WHERE dataset_id = 'nbt19';
INSERT INTO tfl.Fact_EdgeRanking (dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id,
                                  kpi_id, kpi_value, norm_weight, sorted_rnk, alpha, alpha_rnk,
                                  gloss_alpha, gloss_alpha_rnk)
SELECT 'nbt19', f.mode_id, so.station_id, sd.station_id, t.day_code, t.slot_id,
       f.kpi_id, f.kpi_value, f.norm_weight, f.sorted_rnk, f.alpha, f.alpha_rnk, f.gloss_alpha, f.gloss_alpha_rnk
FROM dbo.Fact_EdgeRanking f
JOIN tfl.Map_LegacyStation so ON so.legacy_station_id = f.origin_station_id
JOIN tfl.Map_LegacyStation sd ON sd.legacy_station_id = f.dest_station_id
LEFT JOIN tfl.Map_LegacyTime t ON t.legacy_time_id = f.time_id;   -- NULL time = distance rows

-- ── Station facts ───────────────────────────────────────────
DELETE FROM tfl.Fact_StationActivity WHERE dataset_id = 'nbt19';
INSERT INTO tfl.Fact_StationActivity (dataset_id, station_id, mode_id, day_code, slot_id, entries, exits)
SELECT 'nbt19', f.naptanid, f.mode_id, t.day_code, t.slot_id, f.entries, f.exits
FROM dbo.Fact_StationActivity f
JOIN tfl.Map_LegacyTime t ON t.legacy_time_id = f.time_id;

DELETE FROM tfl.Fact_OD_Demand WHERE dataset_id = 'nbt19';
INSERT INTO tfl.Fact_OD_Demand (dataset_id, origin_station_id, dest_station_id, day_code, slot_id, od_mode, demand)
SELECT 'nbt19', so.station_id, sd.station_id, t.day_code, t.slot_id, f.od_mode, f.demand
FROM dbo.Fact_OD_Demand f
JOIN tfl.Map_LegacyStation so ON so.legacy_station_id = f.origin_station_id
JOIN tfl.Map_LegacyStation sd ON sd.legacy_station_id = f.dest_station_id
JOIN tfl.Map_LegacyTime t     ON t.legacy_time_id = f.time_id;

-- ── Communities ─────────────────────────────────────────────
DELETE FROM tfl.Fact_Community WHERE dataset_id = 'nbt19';
INSERT INTO tfl.Fact_Community (dataset_id, mode_id, kpi_id, method, day_code, slot_id, community_id, size, modularity, color)
SELECT 'nbt19', c.mode_id, c.kpi_id, c.method, t.day_code, t.slot_id, c.community_id, c.size, c.modularity, c.color
FROM dbo.Dim_Community c
LEFT JOIN tfl.Map_LegacyTime t ON t.legacy_time_id = c.time_id;

DELETE FROM tfl.Fact_StationCommunity WHERE dataset_id = 'nbt19';
INSERT INTO tfl.Fact_StationCommunity (dataset_id, station_id, mode_id, kpi_id, method, day_code, slot_id, community_id, modularity)
SELECT 'nbt19', s.station_id, f.mode_id, f.kpi_id, f.method, t.day_code, t.slot_id, f.community_id, f.modularity
FROM dbo.Fact_StationCommunity f
JOIN tfl.Map_LegacyStation s   ON s.legacy_station_id = f.station_id
LEFT JOIN tfl.Map_LegacyTime t ON t.legacy_time_id = f.time_id;

DELETE FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = 'nbt19';
INSERT INTO tfl.Fact_CommunityDendrogram (dataset_id, mode_id, kpi_id, day_code, slot_id, [level], comm_a, comm_b, merge_weight, parent_id)
SELECT 'nbt19', d.mode_id, k.kpi_id, t.day_code, t.slot_id, d.[level], d.comm_a, d.comm_b, d.merge_weight, d.parent_id
FROM dbo.Fact_CommunityDendrogram d
JOIN tfl.Dim_KPI k             ON k.kpi = d.kpi
LEFT JOIN tfl.Map_LegacyTime t ON t.legacy_time_id = d.time_id;

UPDATE tfl.Dim_Dataset SET loaded_at = SYSUTCDATETIME() WHERE dataset_id = 'nbt19';
