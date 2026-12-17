-- ============================================================
-- 07_load_2020_2025.sql — load the staged NUMBAT years into tfl (run after ingest_numbat.Notebook)
-- Each EXEC returns staged vs loaded row counts (they must be equal). Safe to re-run.
-- ============================================================
EXEC tfl.usp_load_numbat 'nbt20';
EXEC tfl.usp_load_numbat 'nbt21';
EXEC tfl.usp_load_numbat 'nbt22';
EXEC tfl.usp_load_numbat 'nbt23';
EXEC tfl.usp_load_numbat 'nbt24';
EXEC tfl.usp_load_numbat 'nbt25';

-- Check: one row per dataset; nbt19 untouched, 2020+ ingested
SELECT d.dataset_id, d.ingested_at,
       (SELECT COUNT(*) FROM tfl.Bridge_DatasetDay     x WHERE x.dataset_id = d.dataset_id) AS day_types,
       (SELECT COUNT(*) FROM tfl.Bridge_DatasetStation x WHERE x.dataset_id = d.dataset_id) AS stations,
       (SELECT COUNT(*) FROM tfl.Dim_EdgeDataset       x WHERE x.dataset_id = d.dataset_id) AS edges,
       (SELECT COUNT_BIG(*) FROM tfl.Fact_LinkLoad     x WHERE x.dataset_id = d.dataset_id) AS link_loads,
       (SELECT COUNT_BIG(*) FROM tfl.Fact_StationActivity x WHERE x.dataset_id = d.dataset_id) AS station_activity,
       (SELECT COUNT(*) FROM tfl.Fact_DQ x WHERE x.dataset_id = d.dataset_id AND x.severity <> 'info') AS dq_issues
FROM tfl.Dim_Dataset d
ORDER BY d.dataset_id;
-- expected (stations / edges / link_loads / station_activity):
--   nbt19  424 / 932 / 0 / 144,758   (frozen legacy)
--   nbt20  425 / 928 / 419,424 / 173,400      nbt21  427 / 932 / 421,056 / 174,216
--   nbt22  427 / 932 / 526,320 / 217,770      nbt23  427 / 932 / 536,010 / 217,770
--   nbt24  427 / 938 / 540,600 / 217,770      nbt25  427 / 937 / 540,090 / 217,770
