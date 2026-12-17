-- ============================================================
-- 04_views.sql — tfl views with the same output shape as the legacy dbo views, plus dataset_id.
-- day   = lower-case native day code ('mtt', 'mon', …), 'all' when time-invariant
-- period = slot code ('AM Peak', '0500-0515', …), 'all' when time-invariant
-- origin/dest_station_id are now NaPTAN ids (legacy: integer row ids); edge_id is dropped.
-- ============================================================

DROP VIEW IF EXISTS tfl.vw_EdgeRankings;
GO
CREATE VIEW tfl.vw_EdgeRankings AS
SELECT
    f.dataset_id,
    f.origin_station_id,
    os.station_id                         AS origin_naptanid,
    os.name                               AS origin_name,
    os.lat                                AS origin_lat,
    os.lon                                AS origin_lon,
    f.dest_station_id,
    ds.station_id                         AS dest_naptanid,
    ds.name                               AS dest_name,
    ds.lat                                AS dest_lat,
    ds.lon                                AS dest_lon,
    COALESCE(LOWER(f.day_code), 'all')    AS day,
    COALESCE(s.code, 'all')               AS period,
    s.granularity,
    m.mode,
    k.kpi,
    f.kpi_value,
    f.norm_weight,
    f.sorted_rnk,
    f.alpha,
    f.alpha_rnk,
    f.gloss_alpha,
    f.gloss_alpha_rnk
FROM      tfl.Fact_EdgeRanking f
JOIN      tfl.Dim_Station os ON os.station_id = f.origin_station_id
JOIN      tfl.Dim_Station ds ON ds.station_id = f.dest_station_id
LEFT JOIN tfl.Dim_Slot    s  ON s.slot_id     = f.slot_id
JOIN      tfl.Dim_Mode    m  ON m.mode_id     = f.mode_id
JOIN      tfl.Dim_KPI     k  ON k.kpi_id      = f.kpi_id;
GO

DROP VIEW IF EXISTS tfl.vw_EdgeActivity;
GO
CREATE VIEW tfl.vw_EdgeActivity AS
SELECT
    f.dataset_id,
    f.origin_station_id,
    os.name           AS origin_name,
    os.lat            AS origin_lat,
    os.lon            AS origin_lon,
    f.dest_station_id,
    ds.name           AS dest_name,
    ds.lat            AS dest_lat,
    ds.lon            AS dest_lon,
    LOWER(f.day_code) AS day,
    s.code            AS period,
    s.granularity,
    m.mode,
    k.kpi,
    f.value
FROM tfl.Fact_EdgeKpi f
JOIN tfl.Dim_Station os ON os.station_id = f.origin_station_id
JOIN tfl.Dim_Station ds ON ds.station_id = f.dest_station_id
JOIN tfl.Dim_Slot    s  ON s.slot_id     = f.slot_id
JOIN tfl.Dim_Mode    m  ON m.mode_id     = f.mode_id
JOIN tfl.Dim_KPI     k  ON k.kpi_id      = f.kpi_id;
GO

DROP VIEW IF EXISTS tfl.vw_StationActivity;
GO
CREATE VIEW tfl.vw_StationActivity AS
SELECT
    f.dataset_id,
    st.station_id     AS naptanid,
    st.name,
    st.lat,
    st.lon,
    LOWER(f.day_code) AS day,
    s.code            AS period,
    s.granularity,
    m.mode,
    f.entries,
    f.exits
FROM tfl.Fact_StationActivity f
JOIN tfl.Dim_Station st ON st.station_id = f.station_id
JOIN tfl.Dim_Slot    s  ON s.slot_id     = f.slot_id
JOIN tfl.Dim_Mode    m  ON m.mode_id     = f.mode_id;
GO

DROP VIEW IF EXISTS tfl.vw_StationCommunity;
GO
CREATE VIEW tfl.vw_StationCommunity AS
SELECT
    sc.dataset_id,
    sc.station_id,
    st.station_id                       AS naptanid,
    st.name,
    st.lat,
    st.lon,
    COALESCE(LOWER(sc.day_code), 'all') AS day,
    COALESCE(s.code, 'all')             AS period,
    COALESCE(s.granularity, 'period')   AS granularity,
    m.mode,
    k.kpi,
    sc.method,
    sc.community_id,
    sc.modularity,
    c.size                              AS community_size,
    c.color                             AS community_color
FROM      tfl.Fact_StationCommunity sc
JOIN      tfl.Dim_Station st ON st.station_id = sc.station_id
JOIN      tfl.Dim_Mode    m  ON m.mode_id     = sc.mode_id
JOIN      tfl.Dim_KPI     k  ON k.kpi_id      = sc.kpi_id
LEFT JOIN tfl.Dim_Slot    s  ON s.slot_id     = sc.slot_id
LEFT JOIN tfl.Fact_Community c
       ON  c.dataset_id   = sc.dataset_id
       AND c.community_id = sc.community_id
       AND c.mode_id      = sc.mode_id
       AND c.kpi_id       = sc.kpi_id
       AND c.method       = sc.method
       AND (c.day_code = sc.day_code OR (c.day_code IS NULL AND sc.day_code IS NULL))
       AND (c.slot_id  = sc.slot_id  OR (c.slot_id  IS NULL AND sc.slot_id  IS NULL));
GO

DROP VIEW IF EXISTS tfl.vw_CommunityDendrogram;
GO
CREATE VIEW tfl.vw_CommunityDendrogram AS
SELECT
    d.dataset_id,
    d.[level],
    d.comm_a,
    d.comm_b,
    d.merge_weight,
    d.parent_id,
    k.kpi,
    m.mode,
    COALESCE(LOWER(d.day_code), 'all') AS day,
    COALESCE(s.code, 'all')            AS period
FROM      tfl.Fact_CommunityDendrogram d
JOIN      tfl.Dim_Mode m ON m.mode_id = d.mode_id
JOIN      tfl.Dim_KPI  k ON k.kpi_id  = d.kpi_id
LEFT JOIN tfl.Dim_Slot s ON s.slot_id = d.slot_id;
GO

DROP VIEW IF EXISTS tfl.vw_DistanceRankingsUndirected;
GO
CREATE VIEW tfl.vw_DistanceRankingsUndirected AS
WITH canonical AS (
    SELECT
        dataset_id,
        CASE WHEN origin_name < dest_name THEN origin_name     ELSE dest_name       END AS node_a,
        CASE WHEN origin_name < dest_name THEN dest_name       ELSE origin_name     END AS node_b,
        CASE WHEN origin_name < dest_name THEN origin_naptanid ELSE dest_naptanid   END AS naptanid_a,
        CASE WHEN origin_name < dest_name THEN dest_naptanid   ELSE origin_naptanid END AS naptanid_b,
        mode,
        MAX(kpi_value)   AS distance_km,
        MIN(alpha)       AS alpha,
        MIN(gloss_alpha) AS gloss_alpha
    FROM tfl.vw_EdgeRankings
    WHERE kpi = 'distance'
    GROUP BY
        dataset_id,
        CASE WHEN origin_name < dest_name THEN origin_name     ELSE dest_name       END,
        CASE WHEN origin_name < dest_name THEN dest_name       ELSE origin_name     END,
        CASE WHEN origin_name < dest_name THEN origin_naptanid ELSE dest_naptanid   END,
        CASE WHEN origin_name < dest_name THEN dest_naptanid   ELSE origin_naptanid END,
        mode
)
SELECT
    dataset_id, node_a, node_b, naptanid_a, naptanid_b, mode, distance_km, alpha, gloss_alpha,
    RANK() OVER (PARTITION BY dataset_id, mode ORDER BY distance_km DESC) AS sorted_rnk,
    RANK() OVER (PARTITION BY dataset_id, mode ORDER BY alpha       ASC)  AS alpha_rnk,
    RANK() OVER (PARTITION BY dataset_id, mode ORDER BY gloss_alpha ASC)  AS gloss_rnk
FROM canonical;
GO
