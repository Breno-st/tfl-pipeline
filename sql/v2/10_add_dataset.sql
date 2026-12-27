-- ============================================================
-- 10_add_dataset.sql — register ONE new NUMBAT year (step 2 of the runbook "Add a NUMBAT year").
-- Edit @year, then:  python scripts/run_sql_remote.py sql/v2/10_add_dataset.sql
-- Idempotent: inserts the Dim_Dataset row and its day types only if missing; never touches other
-- datasets (do NOT re-run 02_seed_reference.sql for a new year — it rebuilds every dataset row).
-- Day types follow NUMBAT: MON / TWT / FRI / SAT / SUN from 2022 (MTT until 2021).
-- ============================================================
DECLARE @year INT = 2026;
DECLARE @id VARCHAR(10) = CONCAT('nbt', RIGHT(CAST(@year AS VARCHAR(4)), 2));

IF NOT EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @id)
    INSERT INTO tfl.Dim_Dataset (dataset_id, [year], label, has_operations, is_frozen, source, loaded_at)
    VALUES (@id, @year, CONCAT('NUMBAT ', @year), 0, 0, CONCAT('NUMBAT outputs NBT', RIGHT(CAST(@year AS VARCHAR(4)), 2), '*'), NULL);

INSERT INTO tfl.Bridge_DatasetDay (dataset_id, day_code)
SELECT @id, x.day_code
FROM (VALUES ('MON'), ('TWT'), ('FRI'), ('SAT'), ('SUN')) x(day_code)
WHERE NOT EXISTS (SELECT 1 FROM tfl.Bridge_DatasetDay b WHERE b.dataset_id = @id AND b.day_code = x.day_code);
GO

SELECT d.dataset_id, d.[year], d.label, d.has_operations, d.is_frozen,
       (SELECT COUNT(*) FROM tfl.Bridge_DatasetDay b WHERE b.dataset_id = d.dataset_id) AS day_types
FROM tfl.Dim_Dataset d
ORDER BY d.dataset_id;
