-- ============================================================
-- 18_northern_line_edge_nbt19.sql — post-review note 4 NORTHERN LINE DATA RECOVERY for the frozen 2019 dataset (additive, idempotent)
--
-- DEFECT: big-cities-transport/src/10_edge_dim_to_parquet.py looked for 'north.txt'; the Neo4j script is 'northen.txt' (canonical spelling). The converter
-- silently skipped the Northern line, so output/dimensions/dim_line_edge.parquet had 926 rows (no Northern line), dbo.Dim_Line_Edge likewise, and
-- 03_migrate_nbt19.sql (which maps legacy line names to NUMBAT codes and has no 'north') could not copy it: tfl.Fact_LineEdge had no 'NOR' rows and
-- tfl.Dim_EdgeDataset.distance_km was NULL for the 94 Tube edges only the Northern line serves. The corrected generator now gives 1,028 rows (102 Northern).
--
-- This script does NOT re-run the legacy migration and does NOT touch dbo (read-only history). It adds only what the defect lost:
--   Flow:  scripts/upload_numbat.py --only dimensions/dim_line_edge.parquet   (the corrected parquet, previous lake copy kept in _recovery_backup)
--          compute_gold.Notebook mode=line_edge19 -> transit_lh.dbo.stg_ne_line_edge (the 'north' rows)
--          EXEC tfl.usp_load_northern_line_edge_nbt19
--          compute_gold.Notebook mode=communities19 -> stg_c19_*  ->  EXEC tfl.usp_reload_structure_communities_nbt19   (kpi 6 ONLY)
-- Frozen legacy analytical values (rankings, edge KPIs, GloSS, legacy alpha, Demand / Service partitions) are never rewritten.
-- ============================================================

DROP PROCEDURE IF EXISTS tfl.usp_load_northern_line_edge_nbt19;
GO
CREATE PROCEDURE tfl.usp_load_northern_line_edge_nbt19 @expected_rows INT
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_ne_line_edge WHERE dataset_id = 'nbt19')
        THROW 50091, 'stg_ne_line_edge is empty - run compute_gold mode=line_edge19 first.', 1;
    IF (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_ne_line_edge WHERE dataset_id = 'nbt19') <> @expected_rows
        THROW 50092, 'stg_ne_line_edge does not hold the expected number of Northern line-edges.', 1;
    IF EXISTS (SELECT 1 FROM transit_lh.dbo.stg_ne_line_edge
               WHERE dataset_id <> 'nbt19' OR line_code <> 'NOR' OR mode_id <> 3 OR distance_km IS NULL OR distance_km <= 0 OR time_min IS NULL OR time_min <= 0
                  OR speed_kmh IS NULL OR speed_kmh <= 0 OR origin_station_id IS NULL OR dest_station_id IS NULL)
        THROW 50093, 'Northern line-edge contract violated (line, mode, distance, time, speed or endpoint).', 1;
    IF EXISTS (SELECT origin_station_id, dest_station_id FROM transit_lh.dbo.stg_ne_line_edge GROUP BY origin_station_id, dest_station_id HAVING COUNT(*) > 1)
        THROW 50094, 'Duplicate Northern directed pair in the staging.', 1;
    IF EXISTS (SELECT 1 FROM transit_lh.dbo.stg_ne_line_edge s
               WHERE NOT EXISTS (SELECT 1 FROM tfl.Dim_EdgeDataset e WHERE e.dataset_id = 'nbt19' AND e.mode_id = s.mode_id
                                 AND e.origin_station_id = s.origin_station_id AND e.dest_station_id = s.dest_station_id)
                  OR NOT EXISTS (SELECT 1 FROM tfl.Dim_Station st WHERE st.station_id = s.origin_station_id)
                  OR NOT EXISTS (SELECT 1 FROM tfl.Dim_Station st WHERE st.station_id = s.dest_station_id))
        THROW 50095, 'A Northern pair is not in the accepted nbt19 edge set / station dimension (orphan reference).', 1;

    DELETE FROM tfl.Fact_LineEdge WHERE dataset_id = 'nbt19' AND line_code = 'NOR';
    INSERT INTO tfl.Fact_LineEdge (dataset_id, mode_id, origin_station_id, dest_station_id, line_code, direction, distance_km, time_min, speed_kmh)
    SELECT dataset_id, mode_id, origin_station_id, dest_station_id, line_code, NULL, distance_km, time_min, speed_kmh
    FROM transit_lh.dbo.stg_ne_line_edge WHERE dataset_id = 'nbt19';

    -- the edge dimension: same rule as 03_migrate_nbt19.sql (MAX distance of the lines serving the pair, sorted line codes), for the pairs the Northern line serves ONLY
    UPDATE e
    SET distance_km = le.distance_km, line_codes = le.line_codes
    FROM tfl.Dim_EdgeDataset e
    JOIN (SELECT mode_id, origin_station_id, dest_station_id, MAX(distance_km) AS distance_km,
                 STRING_AGG(line_code, ',') WITHIN GROUP (ORDER BY line_code) AS line_codes
          FROM tfl.Fact_LineEdge WHERE dataset_id = 'nbt19' GROUP BY mode_id, origin_station_id, dest_station_id) le
      ON le.mode_id = e.mode_id AND le.origin_station_id = e.origin_station_id AND le.dest_station_id = e.dest_station_id
    WHERE e.dataset_id = 'nbt19'
      AND EXISTS (SELECT 1 FROM transit_lh.dbo.stg_ne_line_edge s WHERE s.origin_station_id = e.origin_station_id AND s.dest_station_id = e.dest_station_id AND s.mode_id = e.mode_id);

    SELECT 'northern_line_edge' AS frame,
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_ne_line_edge WHERE dataset_id = 'nbt19') AS staged,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_LineEdge WHERE dataset_id = 'nbt19' AND line_code = 'NOR') AS loaded,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_LineEdge WHERE dataset_id = 'nbt19') AS line_edge_total,
           (SELECT COUNT_BIG(*) FROM tfl.Dim_EdgeDataset WHERE dataset_id = 'nbt19' AND mode_id = 3 AND distance_km IS NULL) AS tube_edges_without_distance,
           (SELECT COUNT_BIG(*) FROM tfl.Dim_EdgeDataset WHERE dataset_id = 'nbt19' AND line_codes LIKE '%NOR%') AS edges_served_by_nor;
END;
GO

-- Structure (kpi 6, the 1/distance partition) of nbt19 ONLY: the Demand and Service partitions (kpi 4 and 7) and every ranking row are not touched.
-- The previous kpi 6 rows are kept once in tfl.Bak_nbt19_NorthernFix_* (never overwritten) so the change can be reverted.
DROP PROCEDURE IF EXISTS tfl.usp_reload_structure_communities_nbt19;
GO
CREATE PROCEDURE tfl.usp_reload_structure_communities_nbt19
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_c19_station_community WHERE dataset_id = 'nbt19' AND kpi_id = 6)
        THROW 50096, 'stg_c19_* has no Structure (kpi 6) rows - run compute_gold mode=communities19 first.', 1;
    IF EXISTS (SELECT 1 FROM tfl.Dim_EdgeDataset WHERE dataset_id = 'nbt19' AND distance_km IS NULL AND mode_id = 3)
        THROW 50097, 'Tube edges without distance remain: run usp_load_northern_line_edge_nbt19 first.', 1;

    IF OBJECT_ID('tfl.Bak_nbt19_NorthernFix_Community') IS NULL
        SELECT * INTO tfl.Bak_nbt19_NorthernFix_Community FROM tfl.Fact_Community WHERE dataset_id = 'nbt19' AND kpi_id = 6;
    IF OBJECT_ID('tfl.Bak_nbt19_NorthernFix_StationCommunity') IS NULL
        SELECT * INTO tfl.Bak_nbt19_NorthernFix_StationCommunity FROM tfl.Fact_StationCommunity WHERE dataset_id = 'nbt19' AND kpi_id = 6;
    IF OBJECT_ID('tfl.Bak_nbt19_NorthernFix_CommunityDendrogram') IS NULL
        SELECT * INTO tfl.Bak_nbt19_NorthernFix_CommunityDendrogram FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = 'nbt19' AND kpi_id = 6;

    DELETE FROM tfl.Fact_Community WHERE dataset_id = 'nbt19' AND kpi_id = 6;
    INSERT INTO tfl.Fact_Community (dataset_id, mode_id, kpi_id, method, day_code, slot_id, community_id, size, modularity, color)
    SELECT dataset_id, mode_id, kpi_id, method, day_code, slot_id, community_id, size, modularity, color
    FROM transit_lh.dbo.stg_c19_community WHERE dataset_id = 'nbt19' AND kpi_id = 6;

    DELETE FROM tfl.Fact_StationCommunity WHERE dataset_id = 'nbt19' AND kpi_id = 6;
    INSERT INTO tfl.Fact_StationCommunity (dataset_id, station_id, mode_id, kpi_id, method, day_code, slot_id, community_id, modularity)
    SELECT dataset_id, station_id, mode_id, kpi_id, method, day_code, slot_id, community_id, modularity
    FROM transit_lh.dbo.stg_c19_station_community WHERE dataset_id = 'nbt19' AND kpi_id = 6;

    DELETE FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = 'nbt19' AND kpi_id = 6;
    INSERT INTO tfl.Fact_CommunityDendrogram (dataset_id, mode_id, kpi_id, day_code, slot_id, [level], comm_a, comm_b, merge_weight, parent_id)
    SELECT dataset_id, mode_id, kpi_id, day_code, slot_id, [level], comm_a, comm_b, merge_weight, parent_id
    FROM transit_lh.dbo.stg_c19_dendrogram WHERE dataset_id = 'nbt19' AND kpi_id = 6;

    SELECT 'community' AS frame, (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_c19_community WHERE dataset_id = 'nbt19' AND kpi_id = 6) AS staged,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_Community WHERE dataset_id = 'nbt19' AND kpi_id = 6) AS loaded
    UNION ALL SELECT 'station_community', (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_c19_station_community WHERE dataset_id = 'nbt19' AND kpi_id = 6),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_StationCommunity WHERE dataset_id = 'nbt19' AND kpi_id = 6)
    UNION ALL SELECT 'dendrogram', (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_c19_dendrogram WHERE dataset_id = 'nbt19' AND kpi_id = 6),
           (SELECT COUNT_BIG(*) FROM tfl.Fact_CommunityDendrogram WHERE dataset_id = 'nbt19' AND kpi_id = 6)
    UNION ALL SELECT 'other_kpis_station_community_untouched', NULL, (SELECT COUNT_BIG(*) FROM tfl.Fact_StationCommunity WHERE dataset_id = 'nbt19' AND kpi_id <> 6);
END;
GO
