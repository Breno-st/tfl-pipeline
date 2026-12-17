-- ============================================================
-- 06_ingest_objects.sql — objects for NUMBAT ingestion (2020 onwards)
--
-- Flow:  ingest_numbat.Notebook (dataset year) → transit_lh.dbo.stg_numbat_* (overwritten per run)
--        → EXEC tfl.usp_load_numbat @dataset_id → tfl tables (DELETE dataset + INSERT, idempotent)
-- The procedure refuses frozen datasets (nbt19) and stops when the staging DQ has errors.
-- ============================================================

-- Raw NUMBAT link loads, line level (one row per NUMBAT link × slot). Edge KPIs are derived from
-- this in Phase 4 (traffic = sum over all lines serving the directed pair).
DROP TABLE IF EXISTS tfl.Fact_LinkLoad;
CREATE TABLE tfl.Fact_LinkLoad (
    dataset_id         VARCHAR(10) NOT NULL,
    mode_id            SMALLINT    NOT NULL,
    origin_station_id  VARCHAR(16) NOT NULL,
    dest_station_id    VARCHAR(16) NOT NULL,
    line_code          VARCHAR(5)  NOT NULL,
    link               VARCHAR(60) NOT NULL,   -- NUMBAT link code, e.g. 'ACTu_DIS_EB>CHPu_DIS_EB@DIS'
    day_code           VARCHAR(3)  NOT NULL,
    slot_id            SMALLINT    NOT NULL,
    passengers         FLOAT       NOT NULL
);
GO

IF NOT EXISTS (SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
               WHERE TABLE_SCHEMA = 'tfl' AND TABLE_NAME = 'Dim_Dataset' AND COLUMN_NAME = 'ingested_at')
    ALTER TABLE tfl.Dim_Dataset ADD ingested_at DATETIME2(0) NULL;
GO

DROP PROCEDURE IF EXISTS tfl.usp_load_numbat;
GO
CREATE PROCEDURE tfl.usp_load_numbat @dataset_id VARCHAR(10)
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id)
        THROW 50001, 'Unknown dataset_id (register it in tfl.Dim_Dataset first).', 1;
    IF EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id AND is_frozen = 1)
        THROW 50002, 'Dataset is frozen legacy (nbt19) and is never reloaded.', 1;
    IF NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_numbat_dq WHERE dataset_id = @dataset_id)
        THROW 50003, 'Staging does not contain this dataset — run ingest_numbat.Notebook for it first.', 1;
    IF EXISTS (SELECT 1 FROM transit_lh.dbo.stg_numbat_dq WHERE dataset_id = @dataset_id AND severity = 'error')
        THROW 50004, 'Staging DQ has errors for this dataset — see transit_lh.dbo.stg_numbat_dq.', 1;

    -- DQ findings (kept for every run)
    DELETE FROM tfl.Fact_DQ WHERE dataset_id = @dataset_id;
    INSERT INTO tfl.Fact_DQ (dataset_id, check_name, severity, detail, value, run_at)
    SELECT dataset_id, check_name, severity, LEFT(detail, 400), value, SYSUTCDATETIME()
    FROM transit_lh.dbo.stg_numbat_dq WHERE dataset_id = @dataset_id;

    -- Stations: add ids not seen before (existing ids keep their coordinates), then dataset scope
    INSERT INTO tfl.Dim_Station (station_id, mode_id, name, lat, lon, mnlc, masc, coord_source)
    SELECT s.station_id, m.mode_id, s.name, s.lat, s.lon, s.mnlc, s.masc, s.coord_source
    FROM transit_lh.dbo.stg_numbat_stations s
    JOIN tfl.Dim_Mode m ON m.mode = s.mode
    WHERE s.dataset_id = @dataset_id
      AND NOT EXISTS (SELECT 1 FROM tfl.Dim_Station d WHERE d.station_id = s.station_id);

    UPDATE d SET d.mnlc = s.mnlc, d.masc = s.masc            -- crosswalk attributes from ingestion (authoritative)
    FROM tfl.Dim_Station d
    JOIN transit_lh.dbo.stg_numbat_stations s ON s.station_id = d.station_id AND s.dataset_id = @dataset_id
    WHERE s.mnlc IS NOT NULL AND (d.mnlc IS NULL OR d.mnlc <> s.mnlc);

    UPDATE d SET d.lat = s.lat, d.lon = s.lon                -- Oasis-sourced stations follow ingestion fixes (COORD_FIX);
    FROM tfl.Dim_Station d                                   -- legacy (2019) coordinates are never touched
    JOIN transit_lh.dbo.stg_numbat_stations s ON s.station_id = d.station_id AND s.dataset_id = @dataset_id
    WHERE d.coord_source = 'oasis' AND s.coord_source = 'oasis'
      AND (ABS(d.lat - s.lat) > 1e-9 OR ABS(d.lon - s.lon) > 1e-9);

    DELETE FROM tfl.Bridge_DatasetStation WHERE dataset_id = @dataset_id;
    INSERT INTO tfl.Bridge_DatasetStation (dataset_id, station_id)
    SELECT DISTINCT dataset_id, station_id FROM transit_lh.dbo.stg_numbat_stations WHERE dataset_id = @dataset_id;

    DELETE FROM tfl.Dim_LineName WHERE dataset_id = @dataset_id;
    INSERT INTO tfl.Dim_LineName (dataset_id, line_code, line_name)
    SELECT dataset_id, line_code, line_name FROM transit_lh.dbo.stg_numbat_line_names WHERE dataset_id = @dataset_id;

    DELETE FROM tfl.Dim_EdgeDataset WHERE dataset_id = @dataset_id;
    INSERT INTO tfl.Dim_EdgeDataset (dataset_id, mode_id, origin_station_id, dest_station_id, distance_km, line_codes)
    SELECT e.dataset_id, m.mode_id, e.origin_station_id, e.dest_station_id, e.distance_km, e.line_codes
    FROM transit_lh.dbo.stg_numbat_edges e
    JOIN tfl.Dim_Mode m ON m.mode = e.mode
    WHERE e.dataset_id = @dataset_id;

    DELETE FROM tfl.Fact_LinkLoad WHERE dataset_id = @dataset_id;
    INSERT INTO tfl.Fact_LinkLoad (dataset_id, mode_id, origin_station_id, dest_station_id, line_code, link,
                                   day_code, slot_id, passengers)
    SELECT l.dataset_id, m.mode_id, l.origin_station_id, l.dest_station_id, l.line_code, l.link,
           l.day_code, s.slot_id, l.passengers
    FROM transit_lh.dbo.stg_numbat_link_loads l
    JOIN tfl.Dim_Mode m ON m.mode = l.mode
    JOIN tfl.Dim_Slot s ON s.granularity = l.granularity AND s.code = l.slot_code
    WHERE l.dataset_id = @dataset_id;

    -- Station activity: integer counts, same convention as the legacy load (CAST truncates)
    DELETE FROM tfl.Fact_StationActivity WHERE dataset_id = @dataset_id;
    INSERT INTO tfl.Fact_StationActivity (dataset_id, station_id, mode_id, day_code, slot_id, entries, exits)
    SELECT a.dataset_id, a.station_id, m.mode_id, a.day_code, s.slot_id,
           CAST(a.entries AS INT), CAST(a.exits AS INT)
    FROM transit_lh.dbo.stg_numbat_station_activity a
    JOIN tfl.Dim_Mode m ON m.mode = a.mode
    JOIN tfl.Dim_Slot s ON s.granularity = a.granularity AND s.code = a.slot_code
    WHERE a.dataset_id = @dataset_id;

    UPDATE tfl.Dim_Dataset SET ingested_at = SYSUTCDATETIME() WHERE dataset_id = @dataset_id;

    -- Load summary (staging vs loaded row counts must match)
    SELECT 'link_loads' AS frame,
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_numbat_link_loads WHERE dataset_id = @dataset_id) AS staged,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_LinkLoad WHERE dataset_id = @dataset_id) AS loaded
    UNION ALL SELECT 'station_activity',
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_numbat_station_activity WHERE dataset_id = @dataset_id),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_StationActivity WHERE dataset_id = @dataset_id)
    UNION ALL SELECT 'edges',
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_numbat_edges WHERE dataset_id = @dataset_id),
           (SELECT COUNT_BIG(*) FROM tfl.Dim_EdgeDataset WHERE dataset_id = @dataset_id)
    UNION ALL SELECT 'stations',
           (SELECT COUNT_BIG(DISTINCT station_id) FROM transit_lh.dbo.stg_numbat_stations WHERE dataset_id = @dataset_id),
           (SELECT COUNT_BIG(*) FROM tfl.Bridge_DatasetStation WHERE dataset_id = @dataset_id);
END;
GO
