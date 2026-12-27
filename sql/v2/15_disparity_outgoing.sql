-- ============================================================
-- 15_disparity_outgoing.sql — design decision 2 outgoing Disparity for Passenger Demand and Service (kpi 4 and 7)
--
-- A SEPARATE, ADDITIVE, VERSIONED object. tfl.Fact_EdgeRanking keeps the LEGACY alpha / alpha_rnk semantics (frozen nbt19,
-- bt-bck/regression/baseline_2019) and is never reused for the corrected statistic; current generation leaves its alpha
-- and alpha_rnk NULL (see 08 / 13 / 14). Every row of tfl.Fact_EdgeDisparity is the corrected methodology; the column
-- product_version names it ('outgoing-v1'), so a corrected 2019 product (dataset nbt19, raw summed passenger flow on the
-- accepted 2019 edge set) has its own identity and never aliases the legacy nbt19 rows.
--
-- Flow:  compute_gold.Notebook mode=disparity (nbt20+) | mode=disparity19 (corrected nbt19)
--        -> transit_lh.dbo.stg_disp_edge_disparity (overwritten per run)
--        -> EXEC tfl.usp_load_disparity @dataset_id, @product_version   (DELETE dataset + version + kpis, INSERT)
--
-- Contract (design decision 2; w = ORIGINAL passenger flow (kpi 4) or ORIGINAL scheduled frequency (kpi 7), never normalised):
--   s_out = sum of the positive outgoing weights of the origin, k_out = number of distinct positive destinations
--   k_out >  1: disparity_status = 'TESTABLE', alpha_out = (1 - w / s_out)^(k_out - 1), disparity_significance = 1 - alpha_out,
--               disparity_rank = DENSE_RANK of the TESTABLE edges of the family by alpha_out ASC (1 = strongest local relevance)
--   k_out <= 1: disparity_status = 'NOT_TESTABLE', disparity_not_testable_reason = 'OUT_DEGREE_LE_ONE';
--               alpha_out, disparity_significance and disparity_rank are NULL (never 0, never rank 1, never an epsilon)
--   outside the positive universe: disparity_status = 'NOT_ELIGIBLE', reason 'NON_POSITIVE_WEIGHT' (weight_original <= 0); same NULLs.
--               compute_gold does not persist these rows (they are the Raw-grid edges without a row; the export labels them); the loader
--               accepts them should a producer represent them.
-- Family = (dataset_id, product_version, mode_id, kpi_id, day_code, slot_id). The rank is computed in compute_gold
-- (gold.disparity_outgoing) on the exact unrounded value; the loader only RE-CHECKS it with the NULL-safe ranking below.
-- No threshold, hypothesis test or FDR exists in this object. No logarithmic transformation either.
-- ============================================================

IF OBJECT_ID('tfl.Fact_EdgeDisparity', 'U') IS NULL
CREATE TABLE tfl.Fact_EdgeDisparity (
    dataset_id                     VARCHAR(10)  NOT NULL,
    product_version                VARCHAR(16)  NOT NULL,     -- 'outgoing-v1'
    mode_id                        SMALLINT     NOT NULL,
    origin_station_id              VARCHAR(16)  NOT NULL,
    dest_station_id                VARCHAR(16)  NOT NULL,
    day_code                       VARCHAR(3)   NOT NULL,
    slot_id                        SMALLINT     NOT NULL,     -- period 1..6 and quarter-hour 101..196 slots
    kpi_id                         SMALLINT     NOT NULL,     -- 4 traffic (Demand), 7 service (Service) only
    weight_original                FLOAT        NOT NULL,     -- original passengers / scheduled trains of the directed pair, lines summed
    s_out                          FLOAT        NOT NULL,     -- outgoing strength of the origin in the family
    k_out                          INT          NOT NULL,     -- number of positive outgoing destinations of the origin
    disparity_status               VARCHAR(12)  NOT NULL,     -- TESTABLE | NOT_TESTABLE | NOT_ELIGIBLE
    disparity_not_testable_reason  VARCHAR(20)  NULL,         -- NULL (TESTABLE) | OUT_DEGREE_LE_ONE (NOT_TESTABLE) | NON_POSITIVE_WEIGHT (NOT_ELIGIBLE)
    alpha_out                      FLOAT        NULL,         -- NULL for NOT_TESTABLE
    disparity_significance         FLOAT        NULL,         -- 1 - alpha_out; NULL for NOT_TESTABLE
    disparity_rank                 INT          NULL          -- dense rank among the TESTABLE edges of the family; NULL for NOT_TESTABLE
);
GO

DROP VIEW IF EXISTS tfl.vw_EdgeDisparity;
GO
CREATE VIEW tfl.vw_EdgeDisparity AS
SELECT f.dataset_id, f.product_version, m.mode, k.kpi, f.mode_id, f.kpi_id,
       f.origin_station_id, f.dest_station_id,
       COALESCE(LOWER(f.day_code), 'all') AS day, COALESCE(s.code, 'all') AS period, s.granularity,
       f.weight_original, f.s_out, f.k_out, f.disparity_status, f.disparity_not_testable_reason,
       f.alpha_out, f.disparity_significance, f.disparity_rank
FROM      tfl.Fact_EdgeDisparity f
JOIN      tfl.Dim_Mode m ON m.mode_id = f.mode_id
JOIN      tfl.Dim_KPI  k ON k.kpi_id  = f.kpi_id
LEFT JOIN tfl.Dim_Slot s ON s.slot_id = f.slot_id;
GO

DROP PROCEDURE IF EXISTS tfl.usp_load_disparity;
GO
CREATE PROCEDURE tfl.usp_load_disparity @dataset_id VARCHAR(10), @product_version VARCHAR(16)
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id)
        THROW 50061, 'Unknown dataset_id (register it in tfl.Dim_Dataset first).', 1;
    IF NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_disp_edge_disparity
                   WHERE dataset_id = @dataset_id AND product_version = @product_version)
        THROW 50062, 'stg_disp_edge_disparity does not contain this dataset and product_version — run compute_gold mode=disparity (or disparity19) first.', 1;
    IF EXISTS (SELECT 1 FROM transit_lh.dbo.stg_disp_edge_disparity WHERE kpi_id NOT IN (4, 7))
        THROW 50063, 'Outgoing Disparity is defined for Demand (4) and Service (7) only — refusing to load another KPI.', 1;
    -- the row contract: TESTABLE has alpha, significance and rank; NOT_TESTABLE has none and the reason OUT_DEGREE_LE_ONE;
    -- NOT_ELIGIBLE has none, the reason NON_POSITIVE_WEIGHT and a weight <= 0
    IF EXISTS (SELECT 1 FROM transit_lh.dbo.stg_disp_edge_disparity
               WHERE dataset_id = @dataset_id AND product_version = @product_version
                 AND ( (disparity_status = 'TESTABLE' AND (alpha_out IS NULL OR disparity_significance IS NULL OR disparity_rank IS NULL
                                                           OR disparity_not_testable_reason IS NOT NULL OR k_out <= 1
                                                           OR alpha_out <= 0 OR alpha_out >= 1))
                    OR (disparity_status = 'NOT_TESTABLE' AND (alpha_out IS NOT NULL OR disparity_significance IS NOT NULL
                                                               OR disparity_rank IS NOT NULL OR k_out > 1
                                                               OR COALESCE(disparity_not_testable_reason, '') <> 'OUT_DEGREE_LE_ONE'))
                    OR (disparity_status = 'NOT_ELIGIBLE' AND (alpha_out IS NOT NULL OR disparity_significance IS NOT NULL
                                                               OR disparity_rank IS NOT NULL OR weight_original > 0
                                                               OR COALESCE(disparity_not_testable_reason, '') <> 'NON_POSITIVE_WEIGHT'))
                    OR disparity_status NOT IN ('TESTABLE', 'NOT_TESTABLE', 'NOT_ELIGIBLE') ))
        THROW 50064, 'Disparity row contract violated (status / alpha_out / significance / rank / reason).', 1;

    DELETE FROM tfl.Fact_EdgeDisparity
    WHERE dataset_id = @dataset_id AND product_version = @product_version
      AND kpi_id IN (SELECT DISTINCT kpi_id FROM transit_lh.dbo.stg_disp_edge_disparity
                     WHERE dataset_id = @dataset_id AND product_version = @product_version);
    INSERT INTO tfl.Fact_EdgeDisparity (dataset_id, product_version, mode_id, origin_station_id, dest_station_id, day_code,
                                        slot_id, kpi_id, weight_original, s_out, k_out, disparity_status,
                                        disparity_not_testable_reason, alpha_out, disparity_significance, disparity_rank)
    SELECT dataset_id, product_version, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id,
           weight_original, s_out, k_out, disparity_status, disparity_not_testable_reason, alpha_out,
           disparity_significance, disparity_rank
    FROM transit_lh.dbo.stg_disp_edge_disparity
    WHERE dataset_id = @dataset_id AND product_version = @product_version;

    -- staged vs loaded, and the NULL-safe re-check of the rank: ranking population = TESTABLE edges only, so the recomputed
    -- DENSE_RANK of every TESTABLE row equals the stored rank and no NOT_TESTABLE row has one (both mismatch counts must be 0)
    SELECT 'edge_disparity' AS frame,
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_disp_edge_disparity WHERE dataset_id = @dataset_id AND product_version = @product_version) AS staged,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeDisparity WHERE dataset_id = @dataset_id AND product_version = @product_version) AS loaded,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeDisparity WHERE dataset_id = @dataset_id AND product_version = @product_version AND disparity_status = 'TESTABLE') AS testable,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeDisparity WHERE dataset_id = @dataset_id AND product_version = @product_version AND disparity_status = 'NOT_TESTABLE') AS not_testable,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeDisparity WHERE dataset_id = @dataset_id AND product_version = @product_version AND disparity_status = 'NOT_ELIGIBLE') AS not_eligible,
           (SELECT COUNT_BIG(*) FROM (
                SELECT disparity_rank,
                       DENSE_RANK() OVER (PARTITION BY mode_id, kpi_id, day_code, slot_id ORDER BY alpha_out ASC) AS rank_check
                FROM tfl.Fact_EdgeDisparity
                WHERE dataset_id = @dataset_id AND product_version = @product_version AND disparity_status = 'TESTABLE') x
            WHERE x.disparity_rank <> x.rank_check) AS rank_mismatch,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeDisparity WHERE dataset_id = @dataset_id AND product_version = @product_version
              AND disparity_status <> 'TESTABLE' AND disparity_rank IS NOT NULL) AS not_testable_ranked;
END;
GO
