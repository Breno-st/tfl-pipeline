-- ============================================================
-- 01_schema.sql — dataset-aware TfL model (schema tfl)
--
-- Lives beside the legacy dbo tables; dbo is untouched until cut-over.
-- Every fact carries dataset_id ('nbt19' … 'nbt25'), day_code (native day type, NULL = all days)
-- and slot_id (Dim_Slot, NULL = time-invariant). No positional surrogate ids.
-- Station key = NaPTAN stop id per mode (stable across years; what the frontend and geometry use).
-- Safe to re-run: drops and recreates the tfl objects only (data is reloaded by 02/03).
-- Fabric Warehouse notes: no tinyint/nvarchar; PKs are NOT ENFORCED (documentation + optimiser).
-- ============================================================

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'tfl')
    EXEC('CREATE SCHEMA tfl');
GO

-- ── Reference dimensions ────────────────────────────────────

DROP TABLE IF EXISTS tfl.Dim_Dataset;
CREATE TABLE tfl.Dim_Dataset (
    dataset_id      VARCHAR(10)  NOT NULL,   -- 'nbt19'
    [year]          SMALLINT     NOT NULL,
    label           VARCHAR(40)  NOT NULL,   -- 'NUMBAT 2019'
    has_operations  BIT          NOT NULL,   -- efficiency / robustness available (2019 only)
    is_frozen       BIT          NOT NULL,   -- migrated legacy outputs, never recomputed
    source          VARCHAR(200) NULL,
    loaded_at       DATETIME2(0) NULL        -- set by the loader when the dataset is complete
);
ALTER TABLE tfl.Dim_Dataset ADD CONSTRAINT PK_Dim_Dataset PRIMARY KEY NONCLUSTERED (dataset_id) NOT ENFORCED;

DROP TABLE IF EXISTS tfl.Dim_DayType;
CREATE TABLE tfl.Dim_DayType (
    day_code   VARCHAR(3)  NOT NULL,   -- MTT, MON, TWT, FRI, SAT, SUN
    label      VARCHAR(20) NOT NULL,   -- 'Mon-to-Thu'
    day_order  SMALLINT    NOT NULL
);
ALTER TABLE tfl.Dim_DayType ADD CONSTRAINT PK_Dim_DayType PRIMARY KEY NONCLUSTERED (day_code) NOT ENFORCED;

-- Native day types available per dataset
DROP TABLE IF EXISTS tfl.Bridge_DatasetDay;
CREATE TABLE tfl.Bridge_DatasetDay (
    dataset_id  VARCHAR(10) NOT NULL,
    day_code    VARCHAR(3)  NOT NULL
);

-- Cross-year frame (MON/TWT/FRI/SAT/SUN); MTT stands in for MON and TWT before 2022
DROP TABLE IF EXISTS tfl.Map_FrameDay;
CREATE TABLE tfl.Map_FrameDay (
    day_code    VARCHAR(3) NOT NULL,
    frame_day   VARCHAR(3) NOT NULL
);

DROP TABLE IF EXISTS tfl.Dim_Slot;
CREATE TABLE tfl.Dim_Slot (
    slot_id      SMALLINT    NOT NULL,   -- period 1..6, qhr 101..196 (101 = 05:00)
    granularity  VARCHAR(10) NOT NULL,   -- 'period' | 'qhr'
    code         VARCHAR(20) NOT NULL,   -- 'Morning' … 'Late' | '0500-0515' …
    numbat_band  VARCHAR(20) NULL,       -- NUMBAT timeband name ('Early' for Morning)
    slot_order   SMALLINT    NOT NULL,
    start_min    SMALLINT    NOT NULL,   -- minutes after 00:00 of the operating day start (05:00 = 300)
    end_min      SMALLINT    NOT NULL,
    in_operating_day BIT     NOT NULL    -- qhr: first 78 slots (05:00–00:30); periods: 1
);
ALTER TABLE tfl.Dim_Slot ADD CONSTRAINT PK_Dim_Slot PRIMARY KEY NONCLUSTERED (slot_id) NOT ENFORCED;

DROP TABLE IF EXISTS tfl.Dim_Mode;
CREATE TABLE tfl.Dim_Mode (
    mode_id  SMALLINT    NOT NULL,       -- same ids as legacy dbo.Dim_Mode
    mode     VARCHAR(20) NOT NULL
);
ALTER TABLE tfl.Dim_Mode ADD CONSTRAINT PK_Dim_Mode PRIMARY KEY NONCLUSTERED (mode_id) NOT ENFORCED;

DROP TABLE IF EXISTS tfl.Dim_KPI;
CREATE TABLE tfl.Dim_KPI (
    kpi_id           SMALLINT    NOT NULL,   -- same ids as legacy dbo.Dim_KPI
    kpi              VARCHAR(30) NOT NULL,
    is_time_variant  BIT         NOT NULL,
    is_operations    BIT         NOT NULL    -- efficiency/distress family (has_operations datasets only)
);
ALTER TABLE tfl.Dim_KPI ADD CONSTRAINT PK_Dim_KPI PRIMARY KEY NONCLUSTERED (kpi_id) NOT ENFORCED;

-- Lines by NUMBAT line code (codes are stable; names change, e.g. Overground 2024/25)
DROP TABLE IF EXISTS tfl.Dim_Line;
CREATE TABLE tfl.Dim_Line (
    line_code  VARCHAR(5)  NOT NULL,   -- 'BAK', 'HAM', 'ELL', … ; 'LO' = legacy all-Overground line
    mode_id    SMALLINT    NOT NULL,
    note       VARCHAR(100) NULL
);
ALTER TABLE tfl.Dim_Line ADD CONSTRAINT PK_Dim_Line PRIMARY KEY NONCLUSTERED (line_code) NOT ENFORCED;

DROP TABLE IF EXISTS tfl.Dim_LineName;
CREATE TABLE tfl.Dim_LineName (
    dataset_id  VARCHAR(10) NOT NULL,
    line_code   VARCHAR(5)  NOT NULL,
    line_name   VARCHAR(60) NOT NULL
);

-- ── Network dimensions ──────────────────────────────────────

DROP TABLE IF EXISTS tfl.Dim_Station;
CREATE TABLE tfl.Dim_Station (
    station_id  VARCHAR(16)  NOT NULL,   -- NaPTAN stop id per mode, e.g. '940GZZLUBST'
    mode_id     SMALLINT     NOT NULL,
    name        VARCHAR(100) NOT NULL,
    lat         FLOAT        NOT NULL,
    lon         FLOAT        NOT NULL,
    mnlc        INT          NULL,       -- NUMBAT master NLC (filled by ingestion crosswalk)
    masc        VARCHAR(8)   NULL,
    coord_source VARCHAR(20) NOT NULL    -- 'legacy_api' (2019 stations) | 'oasis' (added later)
);
ALTER TABLE tfl.Dim_Station ADD CONSTRAINT PK_Dim_Station PRIMARY KEY NONCLUSTERED (station_id) NOT ENFORCED;

-- Stations in scope per dataset
DROP TABLE IF EXISTS tfl.Bridge_DatasetStation;
CREATE TABLE tfl.Bridge_DatasetStation (
    dataset_id  VARCHAR(10) NOT NULL,
    station_id  VARCHAR(16) NOT NULL
);

-- Directed edges per dataset (the network changes between years)
DROP TABLE IF EXISTS tfl.Dim_EdgeDataset;
CREATE TABLE tfl.Dim_EdgeDataset (
    dataset_id         VARCHAR(10)  NOT NULL,
    mode_id            SMALLINT     NOT NULL,
    origin_station_id  VARCHAR(16)  NOT NULL,
    dest_station_id    VARCHAR(16)  NOT NULL,
    distance_km        FLOAT        NULL,   -- geodesic between station coordinates
    line_codes         VARCHAR(100) NULL    -- comma-separated, sorted
);

-- Per-line segment attributes (legacy Dim_Line_Edge; NUMBAT links for later years)
DROP TABLE IF EXISTS tfl.Fact_LineEdge;
CREATE TABLE tfl.Fact_LineEdge (
    dataset_id         VARCHAR(10) NOT NULL,
    mode_id            SMALLINT    NOT NULL,
    origin_station_id  VARCHAR(16) NOT NULL,
    dest_station_id    VARCHAR(16) NOT NULL,
    line_code          VARCHAR(5)  NOT NULL,
    direction          VARCHAR(10) NULL,
    distance_km        FLOAT       NULL,
    time_min           FLOAT       NULL,
    speed_kmh          FLOAT       NULL
);

-- ── Facts ───────────────────────────────────────────────────

DROP TABLE IF EXISTS tfl.Fact_EdgeKpi;           -- legacy Fact_EdgeActivity
CREATE TABLE tfl.Fact_EdgeKpi (
    dataset_id         VARCHAR(10) NOT NULL,
    mode_id            SMALLINT    NOT NULL,
    origin_station_id  VARCHAR(16) NOT NULL,
    dest_station_id    VARCHAR(16) NOT NULL,
    day_code           VARCHAR(3)  NULL,
    slot_id            SMALLINT    NULL,
    kpi_id             SMALLINT    NOT NULL,
    value              FLOAT       NULL
);

DROP TABLE IF EXISTS tfl.Fact_EdgeRanking;
CREATE TABLE tfl.Fact_EdgeRanking (
    dataset_id         VARCHAR(10) NOT NULL,
    mode_id            SMALLINT    NOT NULL,
    origin_station_id  VARCHAR(16) NOT NULL,
    dest_station_id    VARCHAR(16) NOT NULL,
    day_code           VARCHAR(3)  NULL,      -- NULL = time-invariant (distance)
    slot_id            SMALLINT    NULL,
    kpi_id             SMALLINT    NOT NULL,
    kpi_value          FLOAT       NULL,
    norm_weight        FLOAT       NULL,
    sorted_rnk         INT         NULL,
    alpha              FLOAT       NULL,
    alpha_rnk          INT         NULL,
    gloss_alpha        FLOAT       NULL,
    gloss_alpha_rnk    INT         NULL
);

DROP TABLE IF EXISTS tfl.Fact_StationActivity;
CREATE TABLE tfl.Fact_StationActivity (
    dataset_id  VARCHAR(10) NOT NULL,
    station_id  VARCHAR(16) NOT NULL,
    mode_id     SMALLINT    NOT NULL,
    day_code    VARCHAR(3)  NOT NULL,
    slot_id     SMALLINT    NOT NULL,
    entries     INT         NULL,
    exits       INT         NULL
);

DROP TABLE IF EXISTS tfl.Fact_OD_Demand;          -- 2019 only (operations indicators)
CREATE TABLE tfl.Fact_OD_Demand (
    dataset_id         VARCHAR(10) NOT NULL,
    origin_station_id  VARCHAR(16) NOT NULL,
    dest_station_id    VARCHAR(16) NOT NULL,
    day_code           VARCHAR(3)  NOT NULL,
    slot_id            SMALLINT    NOT NULL,
    od_mode            VARCHAR(10) NOT NULL,     -- LU / LO / DLR
    demand             FLOAT       NULL
);

DROP TABLE IF EXISTS tfl.Fact_Community;          -- legacy Dim_Community
CREATE TABLE tfl.Fact_Community (
    dataset_id    VARCHAR(10) NOT NULL,
    mode_id       SMALLINT    NOT NULL,
    kpi_id        SMALLINT    NOT NULL,
    method        VARCHAR(20) NOT NULL,          -- louvain | spectral
    day_code      VARCHAR(3)  NULL,              -- NULL = aggregate over all days/periods
    slot_id       SMALLINT    NULL,
    community_id  INT         NOT NULL,
    size          INT         NULL,
    modularity    FLOAT       NULL,
    color         VARCHAR(20) NULL
);

DROP TABLE IF EXISTS tfl.Fact_StationCommunity;
CREATE TABLE tfl.Fact_StationCommunity (
    dataset_id    VARCHAR(10) NOT NULL,
    station_id    VARCHAR(16) NOT NULL,
    mode_id       SMALLINT    NOT NULL,
    kpi_id        SMALLINT    NOT NULL,
    method        VARCHAR(20) NOT NULL,
    day_code      VARCHAR(3)  NULL,
    slot_id       SMALLINT    NULL,
    community_id  INT         NOT NULL,
    modularity    FLOAT       NULL
);

DROP TABLE IF EXISTS tfl.Fact_CommunityDendrogram;
CREATE TABLE tfl.Fact_CommunityDendrogram (
    dataset_id    VARCHAR(10) NOT NULL,
    mode_id       SMALLINT    NOT NULL,
    kpi_id        SMALLINT    NOT NULL,
    day_code      VARCHAR(3)  NULL,
    slot_id       SMALLINT    NULL,
    [level]       INT         NOT NULL,
    comm_a        INT         NOT NULL,
    comm_b        INT         NOT NULL,
    merge_weight  FLOAT       NOT NULL,
    parent_id     INT         NOT NULL
);

-- Data-quality findings per dataset load (written by ingestion, Phase 3)
DROP TABLE IF EXISTS tfl.Fact_DQ;
CREATE TABLE tfl.Fact_DQ (
    dataset_id  VARCHAR(10)   NOT NULL,
    check_name  VARCHAR(60)   NOT NULL,
    severity    VARCHAR(10)   NOT NULL,   -- error | warning | info
    detail      VARCHAR(400)  NULL,
    value       FLOAT         NULL,
    run_at      DATETIME2(0)  NOT NULL
);

-- Legacy → new key maps (filled by 03_migrate_nbt19.sql; kept for traceability)
DROP TABLE IF EXISTS tfl.Map_LegacyTime;
CREATE TABLE tfl.Map_LegacyTime (
    legacy_time_id  INT         NOT NULL,
    day_code        VARCHAR(3)  NOT NULL,
    slot_id         SMALLINT    NOT NULL
);

DROP TABLE IF EXISTS tfl.Map_LegacyStation;
CREATE TABLE tfl.Map_LegacyStation (
    legacy_station_id  INT         NOT NULL,
    station_id         VARCHAR(16) NOT NULL
);
GO
