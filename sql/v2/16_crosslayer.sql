-- ============================================================
-- 16_crosslayer.sql — review note 3 cross-layer analytics: Structure, Demand and Service
--
-- THREE SEPARATE, ADDITIVE objects. Nothing here alters, aliases or reads-for-write any existing table: the sources
-- (tfl.Fact_EdgeDisparity outgoing-v1, tfl.Fact_StationCommunity, tfl.Fact_Community) are only read by compute_gold, and
-- the frozen nbt19 legacy objects (Fact_EdgeRanking legacy alpha, baseline_2019) are not involved at all.
--
-- Flow:  compute_gold.Notebook mode=crosslayer  (pipeline/crosslayer.py)
--        -> transit_lh.dbo.stg_cl_{alignment, leakage, rank_gap}   (overwritten per run, all requested datasets)
--        -> EXEC tfl.usp_load_crosslayer @dataset_id, @product_version   (DELETE dataset + version, INSERT; idempotent)
--
-- Layers: Structure = geometry, weight 1/distance (proximity, not capacity); Demand = ORIGINAL passenger flow (model-derived);
-- Service = ORIGINAL scheduled frequency (service intensity, NOT capacity / occupancy). Every statistic reports its comparison
-- universe (n_left, n_right, n_common, only-left, only-right, coverage); nothing is imputed or filled with zero.
-- A rank gap is a candidate for service-planning review, never a statement of adequacy, capacity or investment.
-- Aggregate (dataset-level) partitions are stored with day_code 'ALL' and slot_id 0.
-- ============================================================

-- Fact_CrossLayerAlignment: one row per metric and family (mode, day, slot)
--   RAW_DEMAND_SERVICE_TAU_B        Kendall tau-b of the ORIGINAL weights on the directed edges positive in BOTH layers (left = Demand, right = Service)
--   DISPARITY_DEMAND_SERVICE_TAU_B  Kendall tau-b of disparity_significance on the edges TESTABLE in BOTH layers (outgoing-v1)
--   NMI_STRUCTURE_DEMAND | NMI_STRUCTURE_SERVICE | NMI_DEMAND_SERVICE   arithmetic NMI of the primary Louvain partitions on the COMMON stations
--   diagnostics (JSON): tie groups / distinct ranks (tau), community counts and sizes, label-invariant reassignment, contingency, modularity (NMI)
IF OBJECT_ID('tfl.Fact_CrossLayerAlignment', 'U') IS NULL
CREATE TABLE tfl.Fact_CrossLayerAlignment (
    dataset_id       VARCHAR(10)   NOT NULL,
    product_version  VARCHAR(16)   NOT NULL,     -- the Disparity product the family is built on ('outgoing-v1')
    metric           VARCHAR(40)   NOT NULL,
    mode_id          SMALLINT      NOT NULL,
    day_code         VARCHAR(3)    NOT NULL,     -- 'ALL' = dataset aggregate partition
    slot_id          SMALLINT      NOT NULL,     -- period 1..6, quarter-hour 101..196 (tau only), 0 = aggregate
    value            FLOAT         NULL,         -- tau-b or NMI; NULL when it is undefined (fewer than 2 common items, or a constant variable)
    p_value          FLOAT         NULL,         -- tau-b p-value as returned by the implementation; NULL for NMI. Effect/direction is the reading
    n_left           INT           NOT NULL,
    n_right          INT           NOT NULL,
    n_common         INT           NOT NULL,
    n_left_only      INT           NOT NULL,
    n_right_only     INT           NOT NULL,
    coverage_left    FLOAT         NULL,         -- n_common / n_left
    coverage_right   FLOAT         NULL,         -- n_common / n_right
    diagnostics      VARCHAR(8000) NULL
);
GO

-- Fact_CommunityLeakage: Demand-weighted boundary leakage of a partition, per Demand family (mode, day, period 1..6)
--   leakage_ratio = crossing / included passenger weight (directed flows as stored, not symmetrised); edges with an unassigned endpoint
--   are EXCLUDED (reported), never counted as crossing. denominator_identical: the three partitions share one included weight.
IF OBJECT_ID('tfl.Fact_CommunityLeakage', 'U') IS NULL
CREATE TABLE tfl.Fact_CommunityLeakage (
    dataset_id                 VARCHAR(10)  NOT NULL,
    product_version            VARCHAR(16)  NOT NULL,
    partition_layer            VARCHAR(10)  NOT NULL,     -- STRUCTURE | DEMAND | SERVICE
    mode_id                    SMALLINT     NOT NULL,
    day_code                   VARCHAR(3)   NOT NULL,
    slot_id                    SMALLINT     NOT NULL,
    total_passenger_weight     FLOAT        NOT NULL,
    included_passenger_weight  FLOAT        NOT NULL,
    excluded_passenger_weight  FLOAT        NOT NULL,
    crossing_passenger_weight  FLOAT        NOT NULL,
    leakage_ratio              FLOAT        NULL,
    n_edges                    INT          NOT NULL,
    n_included_edges           INT          NOT NULL,
    n_excluded_edges           INT          NOT NULL,
    n_crossing_edges           INT          NOT NULL,
    denominator_identical      BIT          NOT NULL
);
GO

-- Fact_EdgeRankGap: edge-level Demand-Service rank gaps on the directed edges common to both layers, per family (mode, day, period 1..6)
--   RAW:       dense rank (1 = largest) of the ORIGINAL weight within each layer's own positive population; value = original weight
--   DISPARITY: the stored outgoing-v1 dense rank, edges TESTABLE in BOTH layers only; value = disparity_significance
--   rank_gap = service_rank - demand_rank. A diagnostic candidate for service-planning review ONLY.
IF OBJECT_ID('tfl.Fact_EdgeRankGap', 'U') IS NULL
CREATE TABLE tfl.Fact_EdgeRankGap (
    dataset_id         VARCHAR(10)  NOT NULL,
    product_version    VARCHAR(16)  NOT NULL,
    basis              VARCHAR(10)  NOT NULL,     -- RAW | DISPARITY
    mode_id            SMALLINT     NOT NULL,
    day_code           VARCHAR(3)   NOT NULL,
    slot_id            SMALLINT     NOT NULL,
    origin_station_id  VARCHAR(16)  NOT NULL,
    dest_station_id    VARCHAR(16)  NOT NULL,
    demand_value       FLOAT        NOT NULL,
    service_value      FLOAT        NOT NULL,
    demand_rank        INT          NOT NULL,
    service_rank       INT          NOT NULL,
    rank_gap           INT          NOT NULL,
    demand_tie_size    INT          NOT NULL,
    service_tie_size   INT          NOT NULL
);
GO

DROP PROCEDURE IF EXISTS tfl.usp_load_crosslayer;
GO
CREATE PROCEDURE tfl.usp_load_crosslayer @dataset_id VARCHAR(10), @product_version VARCHAR(16)
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id)
        THROW 50071, 'Unknown dataset_id (register it in tfl.Dim_Dataset first).', 1;
    IF NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_cl_alignment WHERE dataset_id = @dataset_id AND product_version = @product_version)
        THROW 50072, 'stg_cl_alignment does not contain this dataset and product_version - run compute_gold mode=crosslayer first.', 1;
    IF NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_cl_leakage WHERE dataset_id = @dataset_id AND product_version = @product_version)
        OR NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_cl_rank_gap WHERE dataset_id = @dataset_id AND product_version = @product_version)
        THROW 50073, 'stg_cl_leakage / stg_cl_rank_gap are empty for this dataset - run compute_gold mode=crosslayer first.', 1;
    -- contract checks BEFORE any write
    IF EXISTS (SELECT 1 FROM transit_lh.dbo.stg_cl_alignment WHERE dataset_id = @dataset_id
               AND metric NOT IN ('RAW_DEMAND_SERVICE_TAU_B', 'DISPARITY_DEMAND_SERVICE_TAU_B', 'NMI_STRUCTURE_DEMAND', 'NMI_STRUCTURE_SERVICE', 'NMI_DEMAND_SERVICE'))
        THROW 50074, 'Unknown cross-layer metric.', 1;
    IF EXISTS (SELECT 1 FROM transit_lh.dbo.stg_cl_alignment WHERE dataset_id = @dataset_id
               AND (n_left_only + n_common <> n_left OR n_right_only + n_common <> n_right OR n_common < 0
                    OR (value IS NOT NULL AND (value < -1 OR value > 1)) OR (metric LIKE 'NMI%' AND value < 0)))
        THROW 50075, 'Cross-layer alignment contract violated (universe arithmetic or value range).', 1;
    IF EXISTS (SELECT 1 FROM transit_lh.dbo.stg_cl_leakage WHERE dataset_id = @dataset_id
               AND (included_passenger_weight + excluded_passenger_weight - total_passenger_weight > 1e-6 OR included_passenger_weight + excluded_passenger_weight - total_passenger_weight < -1e-6
                    OR crossing_passenger_weight > included_passenger_weight + 1e-6 OR leakage_ratio < 0 OR leakage_ratio > 1))
        THROW 50076, 'Leakage contract violated (weights or ratio range).', 1;
    IF EXISTS (SELECT 1 FROM transit_lh.dbo.stg_cl_rank_gap WHERE dataset_id = @dataset_id
               AND (rank_gap <> service_rank - demand_rank OR demand_rank < 1 OR service_rank < 1 OR basis NOT IN ('RAW', 'DISPARITY')))
        THROW 50077, 'Rank-gap contract violated.', 1;

    DELETE FROM tfl.Fact_CrossLayerAlignment WHERE dataset_id = @dataset_id AND product_version = @product_version;
    INSERT INTO tfl.Fact_CrossLayerAlignment (dataset_id, product_version, metric, mode_id, day_code, slot_id, value, p_value, n_left, n_right, n_common,
                                              n_left_only, n_right_only, coverage_left, coverage_right, diagnostics)
    SELECT dataset_id, product_version, metric, mode_id, day_code, slot_id, value, p_value, n_left, n_right, n_common, n_left_only, n_right_only,
           coverage_left, coverage_right, diagnostics
    FROM transit_lh.dbo.stg_cl_alignment WHERE dataset_id = @dataset_id AND product_version = @product_version;

    DELETE FROM tfl.Fact_CommunityLeakage WHERE dataset_id = @dataset_id AND product_version = @product_version;
    INSERT INTO tfl.Fact_CommunityLeakage (dataset_id, product_version, partition_layer, mode_id, day_code, slot_id, total_passenger_weight, included_passenger_weight,
                                           excluded_passenger_weight, crossing_passenger_weight, leakage_ratio, n_edges, n_included_edges, n_excluded_edges,
                                           n_crossing_edges, denominator_identical)
    SELECT dataset_id, product_version, partition_layer, mode_id, day_code, slot_id, total_passenger_weight, included_passenger_weight, excluded_passenger_weight,
           crossing_passenger_weight, leakage_ratio, n_edges, n_included_edges, n_excluded_edges, n_crossing_edges, CAST(denominator_identical AS BIT)
    FROM transit_lh.dbo.stg_cl_leakage WHERE dataset_id = @dataset_id AND product_version = @product_version;

    DELETE FROM tfl.Fact_EdgeRankGap WHERE dataset_id = @dataset_id AND product_version = @product_version;
    INSERT INTO tfl.Fact_EdgeRankGap (dataset_id, product_version, basis, mode_id, day_code, slot_id, origin_station_id, dest_station_id, demand_value, service_value,
                                      demand_rank, service_rank, rank_gap, demand_tie_size, service_tie_size)
    SELECT dataset_id, product_version, basis, mode_id, day_code, slot_id, origin_station_id, dest_station_id, demand_value, service_value, demand_rank,
           service_rank, rank_gap, demand_tie_size, service_tie_size
    FROM transit_lh.dbo.stg_cl_rank_gap WHERE dataset_id = @dataset_id AND product_version = @product_version;

    SELECT 'alignment' AS frame,
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_cl_alignment WHERE dataset_id = @dataset_id AND product_version = @product_version) AS staged,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_CrossLayerAlignment WHERE dataset_id = @dataset_id AND product_version = @product_version) AS loaded
    UNION ALL SELECT 'leakage',
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_cl_leakage WHERE dataset_id = @dataset_id AND product_version = @product_version),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_CommunityLeakage WHERE dataset_id = @dataset_id AND product_version = @product_version)
    UNION ALL SELECT 'rank_gap',
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_cl_rank_gap WHERE dataset_id = @dataset_id AND product_version = @product_version),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeRankGap WHERE dataset_id = @dataset_id AND product_version = @product_version);
END;
GO
