-- ============================================================
-- 13_service_nbt19.sql — the Service perspective (2019 only): trains per directed station pair, summed over every
-- line serving the pair (the project invariants, "Operations indicators").
-- Flow: python scripts/build_freq19.py --out <dir>  →  upload service19/link_freq_nbt19.parquet
--       → compute_gold mode=service19 → transit_lh.dbo.stg_s19_{edge_kpi,ranking,community,station_community,dendrogram}
--       → EXEC tfl.usp_load_service_nbt19
-- Purely additive: registers kpi 'service' (kpi_id 7) and writes ONLY rows with kpi_id = 7 for nbt19. Every existing
-- 2019 row (traffic, distance, efficiencies, distress, communities) is left untouched. Idempotent (delete kpi 7 + insert).
-- Revert: EXEC tfl.usp_remove_service_nbt19.
-- GloSS rank source (policy B; NOT used for 2019 - its regeneration is not authorised): @gloss_rank_source = 'sql' (default, unchanged behaviour) ranks the float gloss_alpha with DENSE_RANK here;
-- 'python' stores the rank staged in gloss_alpha_rnk (pipeline/gold.py gloss_rank, relative equivalence classes) and does NOT recompute it.
-- The staging column exists after a compute_gold run of this version (NULL unless gloss_rank_policy=True): run compute_gold BEFORE deploying this script.
-- Caution: tfl.usp_reload_communities_nbt19 deletes ALL nbt19 community rows (incl. service); re-run
-- usp_load_service_nbt19 after it.
-- ============================================================

IF NOT EXISTS (SELECT 1 FROM tfl.Dim_KPI WHERE kpi_id = 7)
    INSERT INTO tfl.Dim_KPI (kpi_id, kpi, is_time_variant, is_operations) VALUES (7, 'service', 1, 1);
GO

DROP PROCEDURE IF EXISTS tfl.usp_load_service_nbt19;
GO
CREATE PROCEDURE tfl.usp_load_service_nbt19 @gloss_rank_source VARCHAR(6) = 'sql'
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_s19_edge_kpi WHERE dataset_id = 'nbt19' AND kpi_id = 7)
        THROW 50021, 'stg_s19_* is empty — run compute_gold mode=service19 first.', 1;
    IF EXISTS (SELECT 1 FROM transit_lh.dbo.stg_s19_edge_kpi WHERE kpi_id <> 7)
        OR EXISTS (SELECT 1 FROM transit_lh.dbo.stg_s19_ranking WHERE kpi_id <> 7)
        OR EXISTS (SELECT 1 FROM transit_lh.dbo.stg_s19_station_community WHERE kpi_id <> 7)
        THROW 50022, 'stg_s19_* holds a KPI other than service (7) — refusing to load.', 1;
    IF @gloss_rank_source NOT IN ('sql', 'python')
        THROW 50023, '@gloss_rank_source must be sql (DENSE_RANK of the float alpha, the default) or python (the GloSS policy B rank staged by compute_gold gloss_rank_policy=True).', 1;
    IF @gloss_rank_source = 'python' AND EXISTS (SELECT 1 FROM transit_lh.dbo.stg_s19_ranking WHERE dataset_id = 'nbt19' AND kpi_id = 7 AND gloss_alpha IS NOT NULL AND gloss_alpha_rnk IS NULL)
        THROW 50024, 'The staging holds no policy B rank (gloss_alpha_rnk) for this scope — run compute_gold with gloss_rank_policy=True first.', 1;

    DELETE FROM tfl.Fact_EdgeKpi WHERE dataset_id = 'nbt19' AND kpi_id = 7;
    INSERT INTO tfl.Fact_EdgeKpi (dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, value)
    SELECT dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, value
    FROM transit_lh.dbo.stg_s19_edge_kpi WHERE dataset_id = 'nbt19' AND kpi_id = 7;

    -- Ranks as usp_load_gold (NULL-safe alpha rank: design decision 2 current generation leaves the legacy alpha NULL):
-- DENSE_RANK per (mode, kpi, day, slot); 1 = highest weight (sorted) / lowest alpha
    DELETE FROM tfl.Fact_EdgeRanking WHERE dataset_id = 'nbt19' AND kpi_id = 7;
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
    FROM transit_lh.dbo.stg_s19_ranking WHERE dataset_id = 'nbt19' AND kpi_id = 7;

    DELETE FROM tfl.Fact_Community WHERE dataset_id = 'nbt19' AND kpi_id = 7;
    INSERT INTO tfl.Fact_Community (dataset_id, mode_id, kpi_id, method, day_code, slot_id, community_id, size,
                                    modularity, color)
    SELECT dataset_id, mode_id, kpi_id, method, day_code, slot_id, community_id, size, modularity, color
    FROM transit_lh.dbo.stg_s19_community WHERE dataset_id = 'nbt19' AND kpi_id = 7;

    DELETE FROM tfl.Fact_StationCommunity WHERE dataset_id = 'nbt19' AND kpi_id = 7;
    INSERT INTO tfl.Fact_StationCommunity (dataset_id, station_id, mode_id, kpi_id, method, day_code, slot_id,
                                           community_id, modularity)
    SELECT dataset_id, station_id, mode_id, kpi_id, method, day_code, slot_id, community_id, modularity
    FROM transit_lh.dbo.stg_s19_station_community WHERE dataset_id = 'nbt19' AND kpi_id = 7;

    DELETE FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = 'nbt19' AND kpi_id = 7;
    INSERT INTO tfl.Fact_CommunityDendrogram (dataset_id, mode_id, kpi_id, day_code, slot_id, [level], comm_a,
                                              comm_b, merge_weight, parent_id)
    SELECT dataset_id, mode_id, kpi_id, day_code, slot_id, [level], comm_a, comm_b, merge_weight, parent_id
    FROM transit_lh.dbo.stg_s19_dendrogram WHERE dataset_id = 'nbt19' AND kpi_id = 7;

    SELECT 'edge_kpi' AS frame, (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_s19_edge_kpi) AS staged,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeKpi WHERE dataset_id = 'nbt19' AND kpi_id = 7) AS loaded
    UNION ALL SELECT 'ranking', (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_s19_ranking),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeRanking WHERE dataset_id = 'nbt19' AND kpi_id = 7)
    UNION ALL SELECT 'community', (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_s19_community),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_Community WHERE dataset_id = 'nbt19' AND kpi_id = 7)
    UNION ALL SELECT 'station_community', (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_s19_station_community),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_StationCommunity WHERE dataset_id = 'nbt19' AND kpi_id = 7)
    UNION ALL SELECT 'dendrogram', (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_s19_dendrogram),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = 'nbt19' AND kpi_id = 7)
    -- guard: nothing else changed (2019 rows of every other KPI)
    UNION ALL SELECT 'other_kpis_edge_kpi_untouched', NULL,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeKpi WHERE dataset_id = 'nbt19' AND kpi_id <> 7);
END;
GO

DROP PROCEDURE IF EXISTS tfl.usp_remove_service_nbt19;
GO
CREATE PROCEDURE tfl.usp_remove_service_nbt19
AS
BEGIN
    DELETE FROM tfl.Fact_EdgeKpi WHERE dataset_id = 'nbt19' AND kpi_id = 7;
    DELETE FROM tfl.Fact_EdgeRanking WHERE dataset_id = 'nbt19' AND kpi_id = 7;
    DELETE FROM tfl.Fact_Community WHERE dataset_id = 'nbt19' AND kpi_id = 7;
    DELETE FROM tfl.Fact_StationCommunity WHERE dataset_id = 'nbt19' AND kpi_id = 7;
    DELETE FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = 'nbt19' AND kpi_id = 7;
END;
GO
