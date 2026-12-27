-- ============================================================
-- 08_gold_objects.sql — loader for the gold layer (2020 onwards)
--
-- Flow:  compute_gold.Notebook (datasets) → transit_lh.dbo.stg_gold_* (overwritten per run)
--        → EXEC tfl.usp_load_gold @dataset_id → Fact_EdgeKpi, Fact_LineEdge, Fact_EdgeRanking,
--          Fact_Community, Fact_StationCommunity, Fact_CommunityDendrogram (DELETE dataset + INSERT)
-- Ranks are computed here with DENSE_RANK per (mode, kpi, day, slot) — distance has NULL day/slot,
-- so it ranks per (mode, kpi). Rank 1 = highest norm_weight (sorted) / lowest alpha (GloSS; LEGACY Disparity).
-- design decision 2: current generation leaves the legacy alpha NULL (compute_gold passes disparity=None); the corrected Disparity is
-- tfl.Fact_EdgeDisparity (15_disparity_outgoing.sql). The alpha rank is NULL-safe: SQL Server sorts NULL FIRST, so a NULL alpha
-- must never take rank 1 or shift the ranks of the other rows (NULL rows are partitioned apart and their rank is NULL).
-- GloSS rank source (policy B, 2026-12): @gloss_rank_source = 'sql' (default, unchanged behaviour) ranks the float gloss_alpha with DENSE_RANK here;
-- 'python' stores the rank staged in gloss_alpha_rnk (pipeline/gold.py gloss_rank, relative equivalence classes) and does NOT recompute it.
-- The staging column exists after a compute_gold run of this version (NULL unless gloss_rank_policy=True): run compute_gold BEFORE deploying this script.
-- The procedure refuses frozen datasets (nbt19) and datasets not ingested yet.
-- ============================================================

IF NOT EXISTS (SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS
               WHERE TABLE_SCHEMA = 'tfl' AND TABLE_NAME = 'Dim_Dataset' AND COLUMN_NAME = 'gold_loaded_at')
    ALTER TABLE tfl.Dim_Dataset ADD gold_loaded_at DATETIME2(0) NULL;
GO

DROP PROCEDURE IF EXISTS tfl.usp_load_gold;
GO
CREATE PROCEDURE tfl.usp_load_gold @dataset_id VARCHAR(10), @gloss_rank_source VARCHAR(6) = 'sql'
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id)
        THROW 50001, 'Unknown dataset_id (register it in tfl.Dim_Dataset first).', 1;
    IF EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id AND is_frozen = 1)
        THROW 50002, 'Dataset is frozen legacy (nbt19) and is never recomputed.', 1;
    IF NOT EXISTS (SELECT 1 FROM tfl.Dim_EdgeDataset WHERE dataset_id = @dataset_id)
        THROW 50005, 'Dataset not ingested — run tfl.usp_load_numbat first.', 1;
    IF NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_gold_edge_kpi WHERE dataset_id = @dataset_id)
        THROW 50006, 'Gold staging does not contain this dataset — run compute_gold.Notebook for it first.', 1;
    IF @gloss_rank_source NOT IN ('sql', 'python')
        THROW 50007, '@gloss_rank_source must be sql (DENSE_RANK of the float alpha, the default) or python (the GloSS policy B rank staged by compute_gold gloss_rank_policy=True).', 1;
    IF @gloss_rank_source = 'python' AND EXISTS (SELECT 1 FROM transit_lh.dbo.stg_gold_ranking WHERE dataset_id = @dataset_id AND gloss_alpha IS NOT NULL AND gloss_alpha_rnk IS NULL)
        THROW 50008, 'The staging holds no policy B rank (gloss_alpha_rnk) for this scope — run compute_gold with gloss_rank_policy=True first.', 1;

    -- Edge KPIs: traffic / traffic_distances per period (normalised), traffic per QHR (passengers)
    DELETE FROM tfl.Fact_EdgeKpi WHERE dataset_id = @dataset_id;
    INSERT INTO tfl.Fact_EdgeKpi (dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id,
                                  kpi_id, value)
    SELECT dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, value
    FROM transit_lh.dbo.stg_gold_edge_kpi WHERE dataset_id = @dataset_id;

    -- Per-line segments (which NUMBAT lines serve each directed pair)
    DELETE FROM tfl.Fact_LineEdge WHERE dataset_id = @dataset_id;
    INSERT INTO tfl.Fact_LineEdge (dataset_id, mode_id, origin_station_id, dest_station_id, line_code,
                                   direction, distance_km, time_min, speed_kmh)
    SELECT l.dataset_id, l.mode_id, l.origin_station_id, l.dest_station_id, l.line_code,
           NULL, MAX(e.distance_km), NULL, NULL
    FROM tfl.Fact_LinkLoad l
    JOIN tfl.Dim_EdgeDataset e
      ON e.dataset_id = l.dataset_id AND e.mode_id = l.mode_id
     AND e.origin_station_id = l.origin_station_id AND e.dest_station_id = l.dest_station_id
    WHERE l.dataset_id = @dataset_id AND l.slot_id BETWEEN 1 AND 6
    GROUP BY l.dataset_id, l.mode_id, l.origin_station_id, l.dest_station_id, l.line_code;

    -- Rankings
    DELETE FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id;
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
    FROM transit_lh.dbo.stg_gold_ranking WHERE dataset_id = @dataset_id;

    -- Communities (Louvain + Spectral) and Louvain dendrograms
    DELETE FROM tfl.Fact_Community WHERE dataset_id = @dataset_id;
    INSERT INTO tfl.Fact_Community (dataset_id, mode_id, kpi_id, method, day_code, slot_id, community_id, size,
                                    modularity, color)
    SELECT dataset_id, mode_id, kpi_id, method, day_code, slot_id, community_id, size, modularity, color
    FROM transit_lh.dbo.stg_gold_community WHERE dataset_id = @dataset_id;

    DELETE FROM tfl.Fact_StationCommunity WHERE dataset_id = @dataset_id;
    INSERT INTO tfl.Fact_StationCommunity (dataset_id, station_id, mode_id, kpi_id, method, day_code, slot_id,
                                           community_id, modularity)
    SELECT dataset_id, station_id, mode_id, kpi_id, method, day_code, slot_id, community_id, modularity
    FROM transit_lh.dbo.stg_gold_station_community WHERE dataset_id = @dataset_id;

    DELETE FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = @dataset_id;
    INSERT INTO tfl.Fact_CommunityDendrogram (dataset_id, mode_id, kpi_id, day_code, slot_id, [level], comm_a,
                                              comm_b, merge_weight, parent_id)
    SELECT dataset_id, mode_id, kpi_id, day_code, slot_id, [level], comm_a, comm_b, merge_weight, parent_id
    FROM transit_lh.dbo.stg_gold_dendrogram WHERE dataset_id = @dataset_id;

    UPDATE tfl.Dim_Dataset SET gold_loaded_at = SYSUTCDATETIME() WHERE dataset_id = @dataset_id;

    -- Load summary (staging vs loaded row counts must match)
    SELECT 'edge_kpi' AS frame,
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_gold_edge_kpi WHERE dataset_id = @dataset_id) AS staged,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeKpi WHERE dataset_id = @dataset_id) AS loaded
    UNION ALL SELECT 'ranking',
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_gold_ranking WHERE dataset_id = @dataset_id),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id)
    UNION ALL SELECT 'community',
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_gold_community WHERE dataset_id = @dataset_id),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_Community WHERE dataset_id = @dataset_id)
    UNION ALL SELECT 'station_community',
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_gold_station_community WHERE dataset_id = @dataset_id),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_StationCommunity WHERE dataset_id = @dataset_id)
    UNION ALL SELECT 'dendrogram',
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_gold_dendrogram WHERE dataset_id = @dataset_id),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = @dataset_id)
    UNION ALL SELECT 'line_edge', NULL,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_LineEdge WHERE dataset_id = @dataset_id);
END;
GO
