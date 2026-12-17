-- ============================================================
-- 05_verify_nbt19.sql — the 2019 migration lost nothing and changed nothing.
-- For each legacy object: row counts and set differences in both directions (EXCEPT).
-- Pass = legacy_rows = new_rows AND only_legacy = 0 AND only_new = 0 for every row.
-- Read-only.
-- ============================================================
WITH
er_old AS (SELECT origin_naptanid, origin_name, origin_lat, origin_lon, dest_naptanid, dest_name, dest_lat, dest_lon,
                  day, period, granularity, mode, kpi, kpi_value, norm_weight, sorted_rnk, alpha, alpha_rnk,
                  gloss_alpha, gloss_alpha_rnk FROM dbo.vw_EdgeRankings),
er_new AS (SELECT origin_naptanid, origin_name, origin_lat, origin_lon, dest_naptanid, dest_name, dest_lat, dest_lon,
                  day, period, granularity, mode, kpi, kpi_value, norm_weight, sorted_rnk, alpha, alpha_rnk,
                  gloss_alpha, gloss_alpha_rnk FROM tfl.vw_EdgeRankings WHERE dataset_id = 'nbt19'),
ea_old AS (SELECT origin_name, origin_lat, origin_lon, dest_name, dest_lat, dest_lon, day, period, granularity,
                  mode, kpi, value FROM dbo.vw_EdgeActivity),
ea_new AS (SELECT origin_name, origin_lat, origin_lon, dest_name, dest_lat, dest_lon, day, period, granularity,
                  mode, kpi, value FROM tfl.vw_EdgeActivity WHERE dataset_id = 'nbt19'),
sa_old AS (SELECT naptanid, name, lat, lon, day, period, granularity, mode, entries, exits FROM dbo.vw_StationActivity),
sa_new AS (SELECT naptanid, name, lat, lon, day, period, granularity, mode, entries, exits
           FROM tfl.vw_StationActivity WHERE dataset_id = 'nbt19'),
sc_old AS (SELECT naptanid, name, lat, lon, day, period, granularity, mode, kpi, method, community_id, modularity,
                  community_size, community_color FROM dbo.vw_StationCommunity),
sc_new AS (SELECT naptanid, name, lat, lon, day, period, granularity, mode, kpi, method, community_id, modularity,
                  community_size, community_color FROM tfl.vw_StationCommunity WHERE dataset_id = 'nbt19'),
cd_old AS (SELECT [level], comm_a, comm_b, merge_weight, parent_id, kpi, mode, day, period FROM dbo.vw_CommunityDendrogram),
cd_new AS (SELECT [level], comm_a, comm_b, merge_weight, parent_id, kpi, mode, day, period
           FROM tfl.vw_CommunityDendrogram WHERE dataset_id = 'nbt19'),
du_old AS (SELECT node_a, node_b, naptanid_a, naptanid_b, mode, distance_km, alpha, gloss_alpha, sorted_rnk, alpha_rnk, gloss_rnk
           FROM dbo.vw_DistanceRankingsUndirected),
du_new AS (SELECT node_a, node_b, naptanid_a, naptanid_b, mode, distance_km, alpha, gloss_alpha, sorted_rnk, alpha_rnk, gloss_rnk
           FROM tfl.vw_DistanceRankingsUndirected WHERE dataset_id = 'nbt19'),
od_old AS (SELECT so.naptanid AS o, sd.naptanid AS d, t.day, t.[interval] AS period, f.od_mode, f.demand
           FROM dbo.Fact_OD_Demand f
           JOIN dbo.Dim_Station so ON so.station_id = f.origin_station_id
           JOIN dbo.Dim_Station sd ON sd.station_id = f.dest_station_id
           JOIN dbo.Dim_Time t     ON t.time_id = f.time_id),
od_new AS (SELECT f.origin_station_id AS o, f.dest_station_id AS d, LOWER(f.day_code) AS day, s.code AS period, f.od_mode, f.demand
           FROM tfl.Fact_OD_Demand f JOIN tfl.Dim_Slot s ON s.slot_id = f.slot_id WHERE f.dataset_id = 'nbt19'),
le_old AS (SELECT so.naptanid AS o, sd.naptanid AS d, le.distance, le.[time], le.speed
           FROM dbo.Dim_Line_Edge le
           JOIN dbo.Dim_Station so ON so.station_id = le.origin_station_id
           JOIN dbo.Dim_Station sd ON sd.station_id = le.dest_station_id),
le_new AS (SELECT origin_station_id AS o, dest_station_id AS d, distance_km, time_min, speed_kmh
           FROM tfl.Fact_LineEdge WHERE dataset_id = 'nbt19'),
ed_old AS (SELECT so.naptanid AS o, sd.naptanid AS d, e.mode_id
           FROM dbo.Dim_Edge e
           JOIN dbo.Dim_Station so ON so.station_id = e.origin_station_id
           JOIN dbo.Dim_Station sd ON sd.station_id = e.dest_station_id),
ed_new AS (SELECT origin_station_id AS o, dest_station_id AS d, mode_id FROM tfl.Dim_EdgeDataset WHERE dataset_id = 'nbt19')
SELECT 'vw_EdgeRankings' AS object,
       (SELECT COUNT_BIG(*) FROM er_old) AS legacy_rows, (SELECT COUNT_BIG(*) FROM er_new) AS new_rows,
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM er_old EXCEPT SELECT * FROM er_new) x) AS only_legacy,
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM er_new EXCEPT SELECT * FROM er_old) x) AS only_new
UNION ALL SELECT 'vw_EdgeActivity',
       (SELECT COUNT_BIG(*) FROM ea_old), (SELECT COUNT_BIG(*) FROM ea_new),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM ea_old EXCEPT SELECT * FROM ea_new) x),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM ea_new EXCEPT SELECT * FROM ea_old) x)
UNION ALL SELECT 'vw_StationActivity',
       (SELECT COUNT_BIG(*) FROM sa_old), (SELECT COUNT_BIG(*) FROM sa_new),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM sa_old EXCEPT SELECT * FROM sa_new) x),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM sa_new EXCEPT SELECT * FROM sa_old) x)
UNION ALL SELECT 'vw_StationCommunity',
       (SELECT COUNT_BIG(*) FROM sc_old), (SELECT COUNT_BIG(*) FROM sc_new),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM sc_old EXCEPT SELECT * FROM sc_new) x),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM sc_new EXCEPT SELECT * FROM sc_old) x)
UNION ALL SELECT 'vw_CommunityDendrogram',
       (SELECT COUNT_BIG(*) FROM cd_old), (SELECT COUNT_BIG(*) FROM cd_new),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM cd_old EXCEPT SELECT * FROM cd_new) x),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM cd_new EXCEPT SELECT * FROM cd_old) x)
UNION ALL SELECT 'vw_DistanceRankingsUndirected',
       (SELECT COUNT_BIG(*) FROM du_old), (SELECT COUNT_BIG(*) FROM du_new),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM du_old EXCEPT SELECT * FROM du_new) x),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM du_new EXCEPT SELECT * FROM du_old) x)
UNION ALL SELECT 'Fact_OD_Demand',
       (SELECT COUNT_BIG(*) FROM od_old), (SELECT COUNT_BIG(*) FROM od_new),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM od_old EXCEPT SELECT * FROM od_new) x),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM od_new EXCEPT SELECT * FROM od_old) x)
UNION ALL SELECT 'Dim_Line_Edge',
       (SELECT COUNT_BIG(*) FROM le_old), (SELECT COUNT_BIG(*) FROM le_new),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM le_old EXCEPT SELECT * FROM le_new) x),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM le_new EXCEPT SELECT * FROM le_old) x)
UNION ALL SELECT 'Dim_Edge',
       (SELECT COUNT_BIG(*) FROM ed_old), (SELECT COUNT_BIG(*) FROM ed_new),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM ed_old EXCEPT SELECT * FROM ed_new) x),
       (SELECT COUNT_BIG(*) FROM (SELECT * FROM ed_new EXCEPT SELECT * FROM ed_old) x)
UNION ALL SELECT 'Dim_Community',
       (SELECT COUNT_BIG(*) FROM dbo.Dim_Community),
       (SELECT COUNT_BIG(*) FROM tfl.Fact_Community WHERE dataset_id = 'nbt19'), NULL, NULL
UNION ALL SELECT 'Map_LegacyTime',
       (SELECT COUNT_BIG(*) FROM dbo.Dim_Time), (SELECT COUNT_BIG(*) FROM tfl.Map_LegacyTime), NULL, NULL;
