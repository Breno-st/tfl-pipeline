-- ============================================================
-- 11_recompute_communities_nbt19.sql — replace the migrated 2019 communities with a seed-42 recomputation
-- (decision 2026-11-09: every partition compared across years/KPIs must come from the same procedure).
-- Flow: compute_gold mode=communities19 → transit_lh.stg_c19_{community,station_community,dendrogram}
--       → EXEC tfl.usp_reload_communities_nbt19
-- Touches ONLY Fact_Community / Fact_StationCommunity / Fact_CommunityDendrogram for nbt19. The legacy rows are
-- kept once in tfl.Bak_nbt19_* (never overwritten) so the change can be reverted with
-- EXEC tfl.usp_restore_communities_nbt19.
-- ============================================================

DROP PROCEDURE IF EXISTS tfl.usp_reload_communities_nbt19;
GO
CREATE PROCEDURE tfl.usp_reload_communities_nbt19
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_c19_station_community WHERE dataset_id = 'nbt19')
        THROW 50011, 'stg_c19_* is empty — run compute_gold mode=communities19 first.', 1;

    IF OBJECT_ID('tfl.Bak_nbt19_Community') IS NULL
        SELECT * INTO tfl.Bak_nbt19_Community FROM tfl.Fact_Community WHERE dataset_id = 'nbt19';
    IF OBJECT_ID('tfl.Bak_nbt19_StationCommunity') IS NULL
        SELECT * INTO tfl.Bak_nbt19_StationCommunity FROM tfl.Fact_StationCommunity WHERE dataset_id = 'nbt19';
    IF OBJECT_ID('tfl.Bak_nbt19_CommunityDendrogram') IS NULL
        SELECT * INTO tfl.Bak_nbt19_CommunityDendrogram FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = 'nbt19';

    DELETE FROM tfl.Fact_Community WHERE dataset_id = 'nbt19';
    INSERT INTO tfl.Fact_Community (dataset_id, mode_id, kpi_id, method, day_code, slot_id, community_id, size,
                                    modularity, color)
    SELECT dataset_id, mode_id, kpi_id, method, day_code, slot_id, community_id, size, modularity, color
    FROM transit_lh.dbo.stg_c19_community WHERE dataset_id = 'nbt19';

    DELETE FROM tfl.Fact_StationCommunity WHERE dataset_id = 'nbt19';
    INSERT INTO tfl.Fact_StationCommunity (dataset_id, station_id, mode_id, kpi_id, method, day_code, slot_id,
                                           community_id, modularity)
    SELECT dataset_id, station_id, mode_id, kpi_id, method, day_code, slot_id, community_id, modularity
    FROM transit_lh.dbo.stg_c19_station_community WHERE dataset_id = 'nbt19';

    DELETE FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = 'nbt19';
    INSERT INTO tfl.Fact_CommunityDendrogram (dataset_id, mode_id, kpi_id, day_code, slot_id, [level], comm_a,
                                              comm_b, merge_weight, parent_id)
    SELECT dataset_id, mode_id, kpi_id, day_code, slot_id, [level], comm_a, comm_b, merge_weight, parent_id
    FROM transit_lh.dbo.stg_c19_dendrogram WHERE dataset_id = 'nbt19';

    SELECT 'community' AS frame, (SELECT COUNT_BIG(*) FROM tfl.Bak_nbt19_Community) AS legacy_rows,
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_c19_community) AS staged,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_Community WHERE dataset_id = 'nbt19') AS loaded
    UNION ALL SELECT 'station_community', (SELECT COUNT_BIG(*) FROM tfl.Bak_nbt19_StationCommunity),
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_c19_station_community),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_StationCommunity WHERE dataset_id = 'nbt19')
    UNION ALL SELECT 'dendrogram', (SELECT COUNT_BIG(*) FROM tfl.Bak_nbt19_CommunityDendrogram),
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_c19_dendrogram),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = 'nbt19');
END;
GO

DROP PROCEDURE IF EXISTS tfl.usp_restore_communities_nbt19;
GO
CREATE PROCEDURE tfl.usp_restore_communities_nbt19
AS
BEGIN
    IF OBJECT_ID('tfl.Bak_nbt19_Community') IS NULL
        THROW 50012, 'No backup (tfl.Bak_nbt19_*) — nothing to restore.', 1;
    DELETE FROM tfl.Fact_Community WHERE dataset_id = 'nbt19';
    INSERT INTO tfl.Fact_Community SELECT * FROM tfl.Bak_nbt19_Community;
    DELETE FROM tfl.Fact_StationCommunity WHERE dataset_id = 'nbt19';
    INSERT INTO tfl.Fact_StationCommunity SELECT * FROM tfl.Bak_nbt19_StationCommunity;
    DELETE FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = 'nbt19';
    INSERT INTO tfl.Fact_CommunityDendrogram SELECT * FROM tfl.Bak_nbt19_CommunityDendrogram;
END;
GO
