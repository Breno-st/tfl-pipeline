-- ============================================================
-- 14_service_2020_2025.sql — the Service perspective of the 2020+ datasets: trains per directed station pair, summed over
-- every line serving the pair (the project invariants). Same perspective as 13_service_nbt19.sql, one procedure for any dataset.
-- Flow: python scripts/build_freq.py --out service  →  python scripts/upload_numbat.py  (service/link_freq_<ds>.parquet)
--       → compute_gold mode=service datasets=<ids>  → transit_lh.dbo.stg_svc_{edge_kpi,ranking,community,station_community,dendrogram}
--       → EXEC tfl.usp_load_service '<ds>'  (once per dataset)
-- Purely additive: writes ONLY rows with kpi_id = 7 of the dataset; every traffic / distance row is left untouched.
-- Idempotent (delete kpi 7 of the dataset + insert). Revert: EXEC tfl.usp_remove_service '<ds>'.
-- GloSS rank source (policy B, 2026-12): @gloss_rank_source = 'sql' (default, unchanged behaviour) ranks the float gloss_alpha with DENSE_RANK here;
-- 'python' stores the rank staged in gloss_alpha_rnk (pipeline/gold.py gloss_rank, relative equivalence classes) and does NOT recompute it.
-- The staging column exists after a compute_gold run of this version (NULL unless gloss_rank_policy=True): run compute_gold BEFORE deploying this script.
-- Caution: tfl.usp_load_gold deletes ALL rows of a dataset (incl. service): run usp_load_service again after it.
-- ============================================================

IF NOT EXISTS (SELECT 1 FROM tfl.Dim_KPI WHERE kpi_id = 7)
    INSERT INTO tfl.Dim_KPI (kpi_id, kpi, is_time_variant, is_operations) VALUES (7, 'service', 1, 1);
GO

DROP PROCEDURE IF EXISTS tfl.usp_load_service;
GO
CREATE PROCEDURE tfl.usp_load_service @dataset_id VARCHAR(10), @gloss_rank_source VARCHAR(6) = 'sql'
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id)
        THROW 50031, 'Unknown dataset_id (register it in tfl.Dim_Dataset first).', 1;
    IF EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id AND is_frozen = 1)
        THROW 50032, 'Dataset is frozen legacy (nbt19): its Service perspective is loaded by tfl.usp_load_service_nbt19.', 1;
    IF NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_svc_edge_kpi WHERE dataset_id = @dataset_id AND kpi_id = 7)
        THROW 50033, 'stg_svc_* does not contain this dataset — run compute_gold mode=service for it first.', 1;
    IF EXISTS (SELECT 1 FROM transit_lh.dbo.stg_svc_edge_kpi WHERE kpi_id <> 7)
        OR EXISTS (SELECT 1 FROM transit_lh.dbo.stg_svc_ranking WHERE kpi_id <> 7)
        OR EXISTS (SELECT 1 FROM transit_lh.dbo.stg_svc_station_community WHERE kpi_id <> 7)
        THROW 50034, 'stg_svc_* holds a KPI other than service (7) — refusing to load.', 1;
    IF @gloss_rank_source NOT IN ('sql', 'python')
        THROW 50036, '@gloss_rank_source must be sql (DENSE_RANK of the float alpha, the default) or python (the GloSS policy B rank staged by compute_gold gloss_rank_policy=True).', 1;
    IF @gloss_rank_source = 'python' AND EXISTS (SELECT 1 FROM transit_lh.dbo.stg_svc_ranking WHERE dataset_id = @dataset_id AND kpi_id = 7 AND gloss_alpha IS NOT NULL AND gloss_alpha_rnk IS NULL)
        THROW 50037, 'The staging holds no policy B rank (gloss_alpha_rnk) for this scope — run compute_gold with gloss_rank_policy=True first.', 1;

    DELETE FROM tfl.Fact_EdgeKpi WHERE dataset_id = @dataset_id AND kpi_id = 7;
    INSERT INTO tfl.Fact_EdgeKpi (dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, value)
    SELECT dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, value
    FROM transit_lh.dbo.stg_svc_edge_kpi WHERE dataset_id = @dataset_id AND kpi_id = 7;

    -- Ranks as usp_load_gold (NULL-safe alpha rank: design decision 2 current generation leaves the legacy alpha NULL):
-- DENSE_RANK per (mode, kpi, day, slot); 1 = highest weight (sorted) / lowest alpha
    DELETE FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id AND kpi_id = 7;
    INSERT INTO tfl.Fact_EdgeRanking (dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id,
                                      kpi_id, kpi_value, norm_weight, sorted_rnk, alpha, alpha_rnk,
                                      gloss_alpha, gloss_alpha_rnk)
    SELECT dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id,
           kpi_value, norm_weight,
           DENSE_RANK() OVER (PARTITION BY mode_id, kpi_id, day_code, slot_id ORDER BY norm_weight DESC),
           alpha,
           CASE WHEN alpha IS NULL THEN NULL ELSE DENSE_RANK() OVER (PARTITION BY mode_id, kpi_id, day_code, slot_id, CASE WHEN alpha IS NULL THEN 0 ELSE 1 END ORDER BY alpha ASC) END,
           gloss_alpha,
           CASE WHEN @gloss_rank_source = 'python' THEN gloss_alpha_rnk
                ELSE DENSE_RANK() OVER (PARTITION BY mode_id, kpi_id, day_code, slot_id ORDER BY gloss_alpha ASC) END
    FROM transit_lh.dbo.stg_svc_ranking WHERE dataset_id = @dataset_id AND kpi_id = 7;

    DELETE FROM tfl.Fact_Community WHERE dataset_id = @dataset_id AND kpi_id = 7;
    INSERT INTO tfl.Fact_Community (dataset_id, mode_id, kpi_id, method, day_code, slot_id, community_id, size,
                                    modularity, color)
    SELECT dataset_id, mode_id, kpi_id, method, day_code, slot_id, community_id, size, modularity, color
    FROM transit_lh.dbo.stg_svc_community WHERE dataset_id = @dataset_id AND kpi_id = 7;

    DELETE FROM tfl.Fact_StationCommunity WHERE dataset_id = @dataset_id AND kpi_id = 7;
    INSERT INTO tfl.Fact_StationCommunity (dataset_id, station_id, mode_id, kpi_id, method, day_code, slot_id,
                                           community_id, modularity)
    SELECT dataset_id, station_id, mode_id, kpi_id, method, day_code, slot_id, community_id, modularity
    FROM transit_lh.dbo.stg_svc_station_community WHERE dataset_id = @dataset_id AND kpi_id = 7;

    DELETE FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = @dataset_id AND kpi_id = 7;
    INSERT INTO tfl.Fact_CommunityDendrogram (dataset_id, mode_id, kpi_id, day_code, slot_id, [level], comm_a,
                                              comm_b, merge_weight, parent_id)
    SELECT dataset_id, mode_id, kpi_id, day_code, slot_id, [level], comm_a, comm_b, merge_weight, parent_id
    FROM transit_lh.dbo.stg_svc_dendrogram WHERE dataset_id = @dataset_id AND kpi_id = 7;

    SELECT 'edge_kpi' AS frame, (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_svc_edge_kpi WHERE dataset_id = @dataset_id) AS staged,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeKpi WHERE dataset_id = @dataset_id AND kpi_id = 7) AS loaded
    UNION ALL SELECT 'ranking', (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_svc_ranking WHERE dataset_id = @dataset_id),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id AND kpi_id = 7)
    UNION ALL SELECT 'community', (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_svc_community WHERE dataset_id = @dataset_id),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_Community WHERE dataset_id = @dataset_id AND kpi_id = 7)
    UNION ALL SELECT 'station_community', (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_svc_station_community WHERE dataset_id = @dataset_id),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_StationCommunity WHERE dataset_id = @dataset_id AND kpi_id = 7)
    UNION ALL SELECT 'dendrogram', (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_svc_dendrogram WHERE dataset_id = @dataset_id),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = @dataset_id AND kpi_id = 7)
    -- guard: nothing else changed (rows of every other KPI of the dataset)
    UNION ALL SELECT 'other_kpis_edge_kpi_untouched', NULL,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeKpi WHERE dataset_id = @dataset_id AND kpi_id <> 7);
END;
GO

DROP PROCEDURE IF EXISTS tfl.usp_remove_service;
GO
CREATE PROCEDURE tfl.usp_remove_service @dataset_id VARCHAR(10)
AS
BEGIN
    IF EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id AND is_frozen = 1)
        THROW 50035, 'nbt19: use tfl.usp_remove_service_nbt19.', 1;
    DELETE FROM tfl.Fact_EdgeKpi WHERE dataset_id = @dataset_id AND kpi_id = 7;
    DELETE FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id AND kpi_id = 7;
    DELETE FROM tfl.Fact_Community WHERE dataset_id = @dataset_id AND kpi_id = 7;
    DELETE FROM tfl.Fact_StationCommunity WHERE dataset_id = @dataset_id AND kpi_id = 7;
    DELETE FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = @dataset_id AND kpi_id = 7;
END;
GO
