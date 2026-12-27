-- ============================================================
-- 17_disruption.sql — review note 4 corridor indicators and edge-closure (disruption-consequence) products
--
-- TWO SEPARATE, ADDITIVE objects. Nothing here alters, aliases or writes any existing table: the sources (tfl.Fact_EdgeDisparity outgoing-v1,
-- tfl.Dim_EdgeDataset, tfl.Fact_OD_Demand, tfl.Fact_LineEdge, tfl.Dim_Station, tfl.Dim_Slot) are only read by compute_gold. The historical
-- 'distress' / 'robustness' rows of the frozen nbt19 (Fact_EdgeKpi / Fact_EdgeRanking kpi 1) and bt-bck/regression/baseline_2019 are not involved.
--
-- Flow:  compute_gold.Notebook mode=corridor   (pipeline/corridor.py)   -> transit_lh.dbo.stg_cor_corridor   -> EXEC tfl.usp_load_corridor   @dataset_id
--        compute_gold.Notebook mode=disruption (pipeline/disruption.py) -> transit_lh.dbo.stg_dis_consequence -> EXEC tfl.usp_load_disruption @dataset_id, @model_version
--        (one dataset per run; the staging is overwritten each run; each loader is idempotent: DELETE dataset (+ model version), INSERT)
--
-- These are SCENARIO INDICATORS: no failure probability, no prediction of an incident, no forecast of passenger behaviour, no capacity study, no asset
-- condition and no investment recommendation. Frequency is scheduled service intensity, not capacity: passengers_per_train is NOT occupancy.
-- ============================================================

-- Fact_CorridorIndicator: one row per directed edge, day and period (1..6) with a positive passenger or train value
--   passengers / trains   the ORIGINAL period-band totals (tfl.Fact_EdgeDisparity weight_original, Demand kpi 4 / Service kpi 7); absent = no positive value in the source
--   passengers_per_train  = passengers / trains where trains > 0 (passenger intensity per scheduled train PROXY); ppt_status OK | DATA_SERVICE_INCONSISTENCY (trains = 0, passengers > 0)
--   passenger_km_per_hour = passengers_per_hour * distance_km   (hourly average over the operating hours of the band)
--   speed_kmh             = distance_km / time_min * 60 with the FASTEST scheduled line; scheduled / modelled, not observed. speed_status OK | INPUT_MISSING (segment times exist for nbt19 only)
IF OBJECT_ID('tfl.Fact_CorridorIndicator', 'U') IS NULL
CREATE TABLE tfl.Fact_CorridorIndicator (
    dataset_id             VARCHAR(10)  NOT NULL,
    mode_id                SMALLINT     NOT NULL,
    day_code               VARCHAR(3)   NOT NULL,
    slot_id                SMALLINT     NOT NULL,     -- period 1..6
    origin_station_id      VARCHAR(16)  NOT NULL,
    dest_station_id        VARCHAR(16)  NOT NULL,
    passengers             FLOAT        NOT NULL,
    trains                 FLOAT        NOT NULL,
    period_hours           FLOAT        NULL,
    passengers_per_hour    FLOAT        NULL,
    trains_per_hour        FLOAT        NULL,
    passengers_per_train   FLOAT        NULL,
    ppt_status             VARCHAR(30)  NOT NULL,
    distance_km            FLOAT        NULL,
    passenger_km_per_hour  FLOAT        NULL,
    time_min               FLOAT        NULL,
    speed_kmh              FLOAT        NULL,
    speed_status           VARCHAR(16)  NOT NULL
);
GO

-- Fact_EdgeDisruptionConsequence: counterfactual closure of ONE directed physical connection (every parallel line of the pair, that direction only)
--   per (dataset, model_version, impedance_version, edge, day, period). Journeys = OD passengers of tfl.Fact_OD_Demand (original band totals); impedance = the scheduled time
--   of the fastest line (tfl.Fact_LineEdge); transfers between modes and walking links are not modelled; origin = destination journeys use no link (self_od_demand).
--   affected = the edge lies on a shortest path of the OD AND the best path without it is strictly longer (reroutable) or absent (DISCONNECTED: never an infinite,
--   artificial or zero delay, never forced onto foot). A journey with an equally fast alternative (delta = 0) is not affected.
--   mean_delay_min          = sum(q * delta) / sum(q) over the REROUTABLE affected journeys (disconnected ones kept separate); NULL when there are none
--   mean_delay_through_min  = the same over every journey that uses the edge on a shortest path and still has a path (delta = 0 included): the population of the historical EDIT
--   passenger_hours_lost    = sum(q * delta) / 60 over the reroutable affected journeys (delta in minutes): the direct aggregate disruption burden (replaces ELTI)
--   disconnected_share      = disconnected volume / represented_od_demand (o <> d, reachable); disconnected_share_of_affected = disconnected / affected
--   mean_detour_ratio       = passenger-weighted mean of T(-e) / T over the reroutable affected journeys
--   edge_time_source        SCHEDULED | CONNECTOR (zero-distance interchange, 1e-6 min) | IMPUTED (sensitivity impedance only); outside_network_od_demand = OD demand of the family
--                           with a station outside the routable network (reported, not in any denominator)
IF OBJECT_ID('tfl.Fact_EdgeDisruptionConsequence', 'U') IS NULL
CREATE TABLE tfl.Fact_EdgeDisruptionConsequence (
    dataset_id                       VARCHAR(10)  NOT NULL,
    model_version                    VARCHAR(16)  NOT NULL,     -- 'closure-v1'
    impedance_version                VARCHAR(48)  NOT NULL,     -- 'fastest-line-time-v1' (primary) | 'fastest-line-time-v1+median-speed-imputation' (sensitivity)
    mode_id                          SMALLINT     NOT NULL,
    origin_station_id                VARCHAR(16)  NOT NULL,
    dest_station_id                  VARCHAR(16)  NOT NULL,
    day_code                         VARCHAR(3)   NOT NULL,
    slot_id                          SMALLINT     NOT NULL,
    edge_time_source                 VARCHAR(12)  NOT NULL,
    outside_network_od_demand        FLOAT        NOT NULL,
    represented_od_demand            FLOAT        NOT NULL,
    self_od_demand                   FLOAT        NOT NULL,
    unreachable_od_demand            FLOAT        NOT NULL,
    through_od_volume                FLOAT        NOT NULL,
    affected_volume                  FLOAT        NOT NULL,
    affected_share                   FLOAT        NULL,
    reroutable_volume                FLOAT        NOT NULL,
    disconnected_volume              FLOAT        NOT NULL,
    disconnected_share               FLOAT        NULL,
    disconnected_share_of_affected   FLOAT        NULL,
    mean_delay_min                   FLOAT        NULL,
    through_reroutable_volume        FLOAT        NOT NULL,
    mean_delay_through_min           FLOAT        NULL,
    passenger_hours_lost             FLOAT        NOT NULL,
    mean_detour_ratio                FLOAT        NULL,
    max_delay_min                    FLOAT        NULL,
    n_affected_od                    INT          NOT NULL,
    n_disconnected_od                INT          NOT NULL,
    n_negative_delta                 INT          NOT NULL
);
GO

DROP PROCEDURE IF EXISTS tfl.usp_load_corridor;
GO
CREATE PROCEDURE tfl.usp_load_corridor @dataset_id VARCHAR(10)
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id)
        THROW 50081, 'Unknown dataset_id (register it in tfl.Dim_Dataset first).', 1;
    IF NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_cor_corridor WHERE dataset_id = @dataset_id)
        THROW 50082, 'stg_cor_corridor does not contain this dataset - run compute_gold mode=corridor first.', 1;
    IF EXISTS (SELECT 1 FROM transit_lh.dbo.stg_cor_corridor WHERE dataset_id = @dataset_id AND
               (ppt_status NOT IN ('OK', 'DATA_SERVICE_INCONSISTENCY') OR speed_status NOT IN ('OK', 'INPUT_MISSING')
                OR (ppt_status = 'OK' AND (passengers_per_train IS NULL OR trains <= 0 OR ABS(passengers_per_train - passengers / trains) > 1e-6 * (1 + passengers_per_train)))
                OR (ppt_status <> 'OK' AND passengers_per_train IS NOT NULL)
                OR (speed_status = 'OK' AND (speed_kmh IS NULL OR speed_kmh <= 0)) OR (speed_status <> 'OK' AND speed_kmh IS NOT NULL)
                OR passengers < 0 OR trains < 0 OR slot_id < 1 OR slot_id > 6))
        THROW 50083, 'Corridor indicator contract violated (status, p / f, speed or range).', 1;

    DELETE FROM tfl.Fact_CorridorIndicator WHERE dataset_id = @dataset_id;
    INSERT INTO tfl.Fact_CorridorIndicator (dataset_id, mode_id, day_code, slot_id, origin_station_id, dest_station_id, passengers, trains, period_hours, passengers_per_hour,
                                            trains_per_hour, passengers_per_train, ppt_status, distance_km, passenger_km_per_hour, time_min, speed_kmh, speed_status)
    SELECT dataset_id, mode_id, day_code, slot_id, origin_station_id, dest_station_id, passengers, trains, period_hours, passengers_per_hour, trains_per_hour,
           passengers_per_train, ppt_status, distance_km, passenger_km_per_hour, time_min, speed_kmh, speed_status
    FROM transit_lh.dbo.stg_cor_corridor WHERE dataset_id = @dataset_id;

    SELECT 'corridor' AS frame,
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_cor_corridor WHERE dataset_id = @dataset_id) AS staged,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_CorridorIndicator WHERE dataset_id = @dataset_id) AS loaded;
END;
GO

DROP PROCEDURE IF EXISTS tfl.usp_load_disruption;
GO
CREATE PROCEDURE tfl.usp_load_disruption @dataset_id VARCHAR(10), @model_version VARCHAR(16)
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id)
        THROW 50084, 'Unknown dataset_id (register it in tfl.Dim_Dataset first).', 1;
    IF NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_dis_consequence WHERE dataset_id = @dataset_id AND model_version = @model_version)
        THROW 50085, 'stg_dis_consequence does not contain this dataset and model_version - run compute_gold mode=disruption first.', 1;
    IF EXISTS (SELECT 1 FROM transit_lh.dbo.stg_dis_consequence WHERE dataset_id = @dataset_id AND model_version = @model_version AND
               (affected_volume + 1e-6 < disconnected_volume OR ABS(reroutable_volume + disconnected_volume - affected_volume) > 1e-6 * (1 + affected_volume)
                OR passenger_hours_lost < 0 OR (mean_delay_min IS NOT NULL AND mean_delay_min < 0) OR n_negative_delta <> 0
                OR (disconnected_share IS NOT NULL AND (disconnected_share < 0 OR disconnected_share > 1 + 1e-9))
                OR (affected_share IS NOT NULL AND (affected_share < 0 OR affected_share > 1 + 1e-9))
                OR represented_od_demand < 0 OR slot_id < 1 OR slot_id > 6))
        THROW 50086, 'Disruption-consequence contract violated (affected >= disconnected, reroutable + disconnected = affected, PHL >= 0, shares in [0,1], no negative delta).', 1;

    DELETE FROM tfl.Fact_EdgeDisruptionConsequence WHERE dataset_id = @dataset_id AND model_version = @model_version;
    INSERT INTO tfl.Fact_EdgeDisruptionConsequence (dataset_id, model_version, impedance_version, mode_id, origin_station_id, dest_station_id, day_code, slot_id, edge_time_source,
        outside_network_od_demand, represented_od_demand, self_od_demand, unreachable_od_demand, through_od_volume, affected_volume, affected_share, reroutable_volume,
        disconnected_volume, disconnected_share, disconnected_share_of_affected, mean_delay_min, through_reroutable_volume, mean_delay_through_min, passenger_hours_lost,
        mean_detour_ratio, max_delay_min, n_affected_od, n_disconnected_od, n_negative_delta)
    SELECT dataset_id, model_version, impedance_version, mode_id, origin_station_id, dest_station_id, day_code, slot_id, edge_time_source, outside_network_od_demand,
           represented_od_demand, self_od_demand, unreachable_od_demand, through_od_volume, affected_volume, affected_share, reroutable_volume, disconnected_volume,
           disconnected_share, disconnected_share_of_affected, mean_delay_min, through_reroutable_volume, mean_delay_through_min, passenger_hours_lost, mean_detour_ratio,
           max_delay_min, n_affected_od, n_disconnected_od, n_negative_delta
    FROM transit_lh.dbo.stg_dis_consequence WHERE dataset_id = @dataset_id AND model_version = @model_version;

    SELECT 'consequence' AS frame,
           (SELECT COUNT_BIG(*) FROM transit_lh.dbo.stg_dis_consequence WHERE dataset_id = @dataset_id AND model_version = @model_version) AS staged,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeDisruptionConsequence WHERE dataset_id = @dataset_id AND model_version = @model_version) AS loaded;
END;
GO
