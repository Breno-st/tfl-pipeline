-- ============================================================
-- 09_load_gold_2020_2025.sql — load the gold staging into tfl (run after compute_gold.Notebook)
-- Each EXEC returns staged vs loaded row counts (they must be equal). Safe to re-run.
-- ============================================================
EXEC tfl.usp_load_gold 'nbt20';
EXEC tfl.usp_load_gold 'nbt21';
EXEC tfl.usp_load_gold 'nbt22';
EXEC tfl.usp_load_gold 'nbt23';
EXEC tfl.usp_load_gold 'nbt24';
EXEC tfl.usp_load_gold 'nbt25';

-- Check: per dataset and output, rows and rank sanity (every slice starts at rank 1); the corrected Disparity is checked by
-- usp_load_disparity (15_disparity_outgoing.sql)
SELECT r.dataset_id, k.kpi, COALESCE(s.granularity, 'static') AS granularity,
       COUNT(*) AS rows, COUNT(DISTINCT CONCAT(r.mode_id, r.day_code, r.slot_id)) AS slices,
       MIN(r.sorted_rnk) AS min_sorted, MIN(r.gloss_alpha_rnk) AS min_gloss,
       SUM(CASE WHEN r.alpha IS NOT NULL OR r.alpha_rnk IS NOT NULL THEN 1 ELSE 0 END) AS legacy_alpha_rows,   -- expected 0: design decision 2 retired the legacy Disparity for current generation
       SUM(CASE WHEN r.gloss_alpha IS NULL THEN 1 ELSE 0 END) AS null_gloss
FROM tfl.Fact_EdgeRanking r
JOIN tfl.Dim_KPI k ON k.kpi_id = r.kpi_id
LEFT JOIN tfl.Dim_Slot s ON s.slot_id = r.slot_id
GROUP BY r.dataset_id, k.kpi, COALESCE(s.granularity, 'static')
ORDER BY r.dataset_id, k.kpi, granularity;

SELECT d.dataset_id, d.gold_loaded_at,
       (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeKpi x WHERE x.dataset_id = d.dataset_id) AS edge_kpi,
       (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeRanking x WHERE x.dataset_id = d.dataset_id) AS ranking,
       (SELECT COUNT(*) FROM tfl.Fact_Community x WHERE x.dataset_id = d.dataset_id) AS community,
       (SELECT COUNT(*) FROM tfl.Fact_StationCommunity x WHERE x.dataset_id = d.dataset_id) AS station_community,
       (SELECT COUNT(*) FROM tfl.Fact_CommunityDendrogram x WHERE x.dataset_id = d.dataset_id) AS dendrogram,
       (SELECT COUNT(*) FROM tfl.Fact_LineEdge x WHERE x.dataset_id = d.dataset_id) AS line_edge
FROM tfl.Dim_Dataset d
ORDER BY d.dataset_id;
