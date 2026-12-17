-- ============================================================
-- 02_seed_reference.sql — reference rows for the tfl schema (year-independent + dataset registry)
-- Run after 01_schema.sql. Safe to re-run (DELETE + INSERT).
-- ============================================================

-- ── Datasets (registered; loaded_at is set when a dataset's load completes) ──
DELETE FROM tfl.Dim_Dataset;
INSERT INTO tfl.Dim_Dataset (dataset_id, [year], label, has_operations, is_frozen, source, loaded_at) VALUES
 ('nbt19', 2019, 'NUMBAT 2019', 1, 1, 'legacy dbo warehouse (Neo4j chain), migrated as-is', NULL),
 ('nbt20', 2020, 'NUMBAT 2020', 0, 0, 'NUMBAT outputs NBT20*', NULL),
 ('nbt21', 2021, 'NUMBAT 2021', 0, 0, 'NUMBAT outputs NBT21*', NULL),
 ('nbt22', 2022, 'NUMBAT 2022', 0, 0, 'NUMBAT outputs NBT22*', NULL),
 ('nbt23', 2023, 'NUMBAT 2023', 0, 0, 'NUMBAT outputs NBT23*', NULL),
 ('nbt24', 2024, 'NUMBAT 2024', 0, 0, 'NUMBAT outputs NBT24*', NULL),
 ('nbt25', 2025, 'NUMBAT 2025', 0, 0, 'NUMBAT outputs NBT25*', NULL);

-- ── Day types (NUMBAT definitions: MTT 2018–2021, MON/TWT from 2022) ──
DELETE FROM tfl.Dim_DayType;
INSERT INTO tfl.Dim_DayType (day_code, label, day_order) VALUES
 ('MTT', 'Mon-to-Thu', 1),
 ('MON', 'Monday',     2),
 ('TWT', 'Tue-to-Thu', 3),
 ('FRI', 'Friday',     5),
 ('SAT', 'Saturday',   6),
 ('SUN', 'Sunday',     7);

DELETE FROM tfl.Bridge_DatasetDay;
INSERT INTO tfl.Bridge_DatasetDay (dataset_id, day_code)
SELECT d.dataset_id, x.day_code
FROM tfl.Dim_Dataset d
CROSS JOIN (VALUES ('MTT'), ('MON'), ('TWT'), ('FRI'), ('SAT'), ('SUN')) x(day_code)
WHERE (d.[year] <= 2021 AND x.day_code IN ('MTT', 'FRI', 'SAT', 'SUN'))
   OR (d.[year] >= 2022 AND x.day_code IN ('MON', 'TWT', 'FRI', 'SAT', 'SUN'));

DELETE FROM tfl.Map_FrameDay;
INSERT INTO tfl.Map_FrameDay (day_code, frame_day) VALUES
 ('MTT', 'MON'), ('MTT', 'TWT'),
 ('MON', 'MON'), ('TWT', 'TWT'), ('FRI', 'FRI'), ('SAT', 'SAT'), ('SUN', 'SUN');

-- ── Slots: 6 periods (1..6) + 96 quarter-hours (101..196, 101 = 05:00) ──
-- Period bounds verified against the 2019 QHR columns (Late = 22:00–05:00, includes Night + Early).
DELETE FROM tfl.Dim_Slot;
INSERT INTO tfl.Dim_Slot (slot_id, granularity, code, numbat_band, slot_order, start_min, end_min, in_operating_day) VALUES
 (1, 'period', 'Morning', 'Early',   1,  300,  420, 1),
 (2, 'period', 'AM Peak', 'AM Peak', 2,  420,  600, 1),
 (3, 'period', 'Midday',  'Midday',  3,  600,  960, 1),
 (4, 'period', 'PM Peak', 'PM Peak', 4,  960, 1140, 1),
 (5, 'period', 'Evening', 'Evening', 5, 1140, 1320, 1),
 (6, 'period', 'Late',    'Late',    6, 1320, 1740, 1);

INSERT INTO tfl.Dim_Slot (slot_id, granularity, code, numbat_band, slot_order, start_min, end_min, in_operating_day)
SELECT
    101 + n.i,
    'qhr',
    RIGHT('0' + CAST(((300 + 15 * n.i) % 1440) / 60 AS VARCHAR(2)), 2)
      + RIGHT('0' + CAST(((300 + 15 * n.i) % 1440) % 60 AS VARCHAR(2)), 2) + '-'
      + RIGHT('0' + CAST(((315 + 15 * n.i) % 1440) / 60 AS VARCHAR(2)), 2)
      + RIGHT('0' + CAST(((315 + 15 * n.i) % 1440) % 60 AS VARCHAR(2)), 2),
    NULL,
    n.i + 1,
    300 + 15 * n.i,
    315 + 15 * n.i,
    CASE WHEN n.i < 78 THEN 1 ELSE 0 END      -- operating day 05:00–00:30
FROM (SELECT t.d * 10 + u.d AS i
      FROM (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) t(d)
      CROSS JOIN (VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9)) u(d)) n
WHERE n.i < 96;

-- ── Modes and KPIs (ids identical to legacy dbo) ──
DELETE FROM tfl.Dim_Mode;
INSERT INTO tfl.Dim_Mode (mode_id, mode) VALUES (1, 'dlr'), (2, 'overground'), (3, 'tube');

DELETE FROM tfl.Dim_KPI;
INSERT INTO tfl.Dim_KPI (kpi_id, kpi, is_time_variant, is_operations) VALUES
 (1, 'distress',          1, 1),
 (2, 'efficiencies',      1, 1),
 (3, 'loads',             1, 1),
 (4, 'traffic',           1, 0),
 (5, 'traffic_distances', 1, 0),
 (6, 'distance',          0, 0);

-- ── Lines by NUMBAT code (Elizabeth line and trams are out of scope) ──
DELETE FROM tfl.Dim_Line;
INSERT INTO tfl.Dim_Line (line_code, mode_id, note) VALUES
 ('BAK', 3, NULL), ('CEN', 3, NULL), ('DIS', 3, NULL), ('HAM', 3, 'Hammersmith & City and Circle'),
 ('JUB', 3, NULL), ('MET', 3, NULL), ('NOR', 3, NULL), ('PIC', 3, NULL), ('VIC', 3, NULL), ('WAC', 3, NULL),
 ('ELL', 2, NULL), ('GOB', 2, NULL), ('NLL', 2, NULL), ('URL', 2, NULL), ('WAG', 2, NULL), ('WEL', 2, NULL),
 ('LO',  2, 'legacy 2019 only: all Overground lines as one'),
 ('DLR', 1, NULL);

-- 2019 names as they appear in NBT19 Link_Loads (later datasets are added by ingestion)
DELETE FROM tfl.Dim_LineName WHERE dataset_id = 'nbt19';
INSERT INTO tfl.Dim_LineName (dataset_id, line_code, line_name) VALUES
 ('nbt19', 'BAK', 'Bakerloo'), ('nbt19', 'CEN', 'Central'), ('nbt19', 'DIS', 'District'),
 ('nbt19', 'HAM', 'H&C and Circle'), ('nbt19', 'JUB', 'Jubilee'), ('nbt19', 'MET', 'Metropolitan'),
 ('nbt19', 'NOR', 'Northern'), ('nbt19', 'PIC', 'Piccadilly'), ('nbt19', 'VIC', 'Victoria'),
 ('nbt19', 'WAC', 'Waterloo & City'),
 ('nbt19', 'ELL', 'LO East London'), ('nbt19', 'GOB', 'LO Gospel Oak-Barking'),
 ('nbt19', 'NLL', 'LO North London'), ('nbt19', 'URL', 'LO Romford-Upminster'),
 ('nbt19', 'WAG', 'LO West Anglia'), ('nbt19', 'WEL', 'LO Watford-Euston'),
 ('nbt19', 'LO',  'London Overground'),
 ('nbt19', 'DLR', 'DLR');

SELECT 'Dim_Dataset' tbl, COUNT(*) n FROM tfl.Dim_Dataset UNION ALL
SELECT 'Bridge_DatasetDay', COUNT(*) FROM tfl.Bridge_DatasetDay UNION ALL
SELECT 'Dim_Slot', COUNT(*) FROM tfl.Dim_Slot UNION ALL
SELECT 'Dim_Line', COUNT(*) FROM tfl.Dim_Line;
-- expected: 7, 32 (3×4 + 4×5), 102, 18
