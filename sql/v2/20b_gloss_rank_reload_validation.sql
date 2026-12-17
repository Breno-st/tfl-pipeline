-- ============================================================
-- 20b_gloss_rank_reload_validation.sql — ISOLATED validation twin of the GloSS ranking-only reload (NOT a production script).
-- Writes ONLY to the new schema val_rl of transit_wh. It READS tfl.Fact_EdgeRanking (a copy of nbt20-nbt25 is taken into val_rl.Fact_EdgeRanking),
-- tfl.Dim_Dataset, and transit_lh.dbo.stg_valpb_ranking (the validation staging written by validate_policy_b.Notebook). It never writes to tfl.*, dbo.*,
-- stg_gold_* / stg_svc_* / stg_s19_*, Files/export or Files/export_src.
-- The procedures below are DERIVED from 20_gloss_rank_reload.sql (tfl -> val_rl for the ranking, backup and procedure names; staging block ->
-- val_rl.Stage_EdgeRanking, a warehouse-local copy of the validation staging so that negative tests can alter it). scripts/test_gloss_rank_reload_contract.py
-- fails if the text differs; regenerate with `python scripts/test_gloss_rank_reload_contract.py --write`.
-- Setup flow: this script (copy of the stored rows) -> INSERT INTO val_rl.Stage_EdgeRanking SELECT * FROM transit_lh.dbo.stg_valpb_ranking WHERE dataset_id = '<ds>'
--             -> EXEC val_rl.usp_reload_gloss_rank '<ds>', <rows> / EXEC val_rl.usp_restore_gloss_rank '<ds>'
-- ============================================================

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'val_rl')
    EXEC('CREATE SCHEMA val_rl');
GO

DROP TABLE IF EXISTS val_rl.Fact_EdgeRanking;
GO
SELECT * INTO val_rl.Fact_EdgeRanking FROM tfl.Fact_EdgeRanking WHERE dataset_id IN ('nbt20', 'nbt21', 'nbt22', 'nbt23', 'nbt24', 'nbt25');
GO
DROP TABLE IF EXISTS val_rl.Bak_gloss_EdgeRanking;
GO
DROP TABLE IF EXISTS val_rl.Stage_EdgeRanking;
GO
CREATE TABLE val_rl.Stage_EdgeRanking (
    dataset_id VARCHAR(10) NOT NULL, mode_id SMALLINT NOT NULL, origin_station_id VARCHAR(16) NOT NULL, dest_station_id VARCHAR(16) NOT NULL,
    day_code VARCHAR(3) NULL, slot_id SMALLINT NULL, kpi_id SMALLINT NOT NULL, kpi_value FLOAT NULL, norm_weight FLOAT NULL, alpha FLOAT NULL,
    gloss_alpha FLOAT NULL, gloss_alpha_rnk INT NULL);
GO
DROP VIEW IF EXISTS val_rl.vw_GlossRankStage;
GO
-- default: the warehouse-local stage (negative tests alter its rows). The positive runs re-create the view over the validation lakehouse staging
-- (FROM transit_lh.dbo.stg_valpb_ranking), the same cross-database read the production view performs.
CREATE VIEW val_rl.vw_GlossRankStage AS
SELECT dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, kpi_value, norm_weight, alpha, gloss_alpha, gloss_alpha_rnk
FROM val_rl.Stage_EdgeRanking;
GO
DROP TABLE IF EXISTS val_rl.TestLog;
GO
CREATE TABLE val_rl.TestLog (test VARCHAR(200) NOT NULL, dataset_id VARCHAR(10) NULL, expected VARCHAR(40) NOT NULL, observed VARCHAR(200) NULL, ok BIT NOT NULL);
GO

-- ==== PROCEDURES (derived from 20_gloss_rank_reload.sql by scripts/test_gloss_rank_reload_contract.py --write; do not edit) ====
DROP PROCEDURE IF EXISTS val_rl.usp_reload_gloss_rank;
GO
CREATE PROCEDURE val_rl.usp_reload_gloss_rank @dataset_id VARCHAR(10), @expected_rows BIGINT
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id)
        THROW 50201, 'Unknown dataset_id.', 1;
    IF EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id AND is_frozen = 1)
        THROW 50202, 'Dataset is frozen legacy (nbt19) and is never recomputed.', 1;
    IF @dataset_id NOT IN ('nbt20', 'nbt21', 'nbt22', 'nbt23', 'nbt24', 'nbt25')
        THROW 50203, 'Unsupported dataset: the GloSS ranking-only reload covers nbt20-nbt25.', 1;
    IF NOT EXISTS (SELECT 1 FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id)
        THROW 50204, 'The dataset has no stored ranking rows to update.', 1;


    IF (SELECT COUNT_BIG(*) FROM val_rl.vw_GlossRankStage WHERE dataset_id = @dataset_id) <> @expected_rows
        THROW 50205, 'The staging does not hold the expected number of rows (check the SQL endpoint is synchronised, then pass the staged count).', 1;
    IF EXISTS (SELECT 1 FROM val_rl.vw_GlossRankStage WHERE dataset_id = @dataset_id GROUP BY mode_id, origin_station_id, dest_station_id, ISNULL(day_code, '~'), ISNULL(slot_id, -1), kpi_id HAVING COUNT(*) > 1)
        THROW 50206, 'Duplicate keys in the staged ranking.', 1;
    IF EXISTS (SELECT 1 FROM val_rl.vw_GlossRankStage WHERE dataset_id = @dataset_id AND gloss_alpha IS NOT NULL AND (gloss_alpha_rnk IS NULL OR gloss_alpha_rnk < 1))
        THROW 50207, 'The staging holds no policy B rank (gloss_alpha_rnk) for some row: run compute_gold with gloss_rank_policy=True first.', 1;
    IF EXISTS (SELECT 1 FROM val_rl.vw_GlossRankStage WHERE dataset_id = @dataset_id AND gloss_alpha IS NULL AND gloss_alpha_rnk IS NOT NULL)
        THROW 50208, 'A staged rank without a staged gloss_alpha.', 1;
    IF (SELECT COUNT_BIG(*) FROM val_rl.vw_GlossRankStage WHERE dataset_id = @dataset_id) <> (SELECT COUNT_BIG(*) FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id)
        THROW 50209, 'The staged population differs in size from the stored ranking rows.', 1;
    IF EXISTS (SELECT 1 FROM val_rl.vw_GlossRankStage s WHERE s.dataset_id = @dataset_id AND NOT EXISTS (
               SELECT 1 FROM val_rl.Fact_EdgeRanking t WHERE t.dataset_id = @dataset_id AND t.mode_id = s.mode_id AND t.origin_station_id = s.origin_station_id
                  AND t.dest_station_id = s.dest_station_id AND ISNULL(t.day_code, '~') = ISNULL(s.day_code, '~') AND ISNULL(t.slot_id, -1) = ISNULL(s.slot_id, -1) AND t.kpi_id = s.kpi_id))
        THROW 50210, 'A staged key is not in the stored ranking rows (the population must be identical).', 1;
    IF EXISTS (SELECT 1 FROM val_rl.vw_GlossRankStage s JOIN val_rl.Fact_EdgeRanking t
                 ON s.dataset_id = @dataset_id AND t.dataset_id = @dataset_id AND t.mode_id = s.mode_id AND t.origin_station_id = s.origin_station_id AND t.dest_station_id = s.dest_station_id
                AND ISNULL(t.day_code, '~') = ISNULL(s.day_code, '~') AND ISNULL(t.slot_id, -1) = ISNULL(s.slot_id, -1) AND t.kpi_id = s.kpi_id
               WHERE ISNULL(t.kpi_value, -1e300) <> ISNULL(s.kpi_value, -1e300) OR ISNULL(t.norm_weight, -1e300) <> ISNULL(s.norm_weight, -1e300)
                  OR ISNULL(t.alpha, -1e300) <> ISNULL(s.alpha, -1e300))
        THROW 50211, 'Staged kpi_value / norm_weight / alpha differ from the stored rows: the inputs are not those of the stored ranking.', 1;

    IF OBJECT_ID('val_rl.Bak_gloss_EdgeRanking', 'U') IS NULL
        SELECT TOP 0 * INTO val_rl.Bak_gloss_EdgeRanking FROM val_rl.Fact_EdgeRanking;
    IF NOT EXISTS (SELECT 1 FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id)
    BEGIN
        INSERT INTO val_rl.Bak_gloss_EdgeRanking SELECT * FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id;
        IF (SELECT COUNT_BIG(*) FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) <> (SELECT COUNT_BIG(*) FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id)
           OR EXISTS (SELECT 1 FROM (SELECT * FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id EXCEPT SELECT * FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id) x)
           OR EXISTS (SELECT 1 FROM (SELECT * FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id EXCEPT SELECT * FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) x)
        BEGIN
            DELETE FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id;
            THROW 50212, 'The backup of the ranking rows is not complete: it was removed, nothing was changed.', 1;
        END;
    END
    ELSE IF (SELECT COUNT_BIG(*) FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) <> (SELECT COUNT_BIG(*) FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id)
        THROW 50213, 'The existing backup of this dataset differs in size from the stored rows: restore or investigate before reloading.', 1;

    BEGIN TRY
        BEGIN TRANSACTION;
        UPDATE t
        SET gloss_alpha = s.gloss_alpha, gloss_alpha_rnk = s.gloss_alpha_rnk
        FROM val_rl.Fact_EdgeRanking t
        JOIN val_rl.vw_GlossRankStage s
          ON s.dataset_id = @dataset_id AND t.dataset_id = @dataset_id AND t.mode_id = s.mode_id AND t.origin_station_id = s.origin_station_id AND t.dest_station_id = s.dest_station_id
         AND ISNULL(t.day_code, '~') = ISNULL(s.day_code, '~') AND ISNULL(t.slot_id, -1) = ISNULL(s.slot_id, -1) AND t.kpi_id = s.kpi_id
        WHERE t.dataset_id = @dataset_id;
        IF (SELECT COUNT_BIG(*) FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id) <> (SELECT COUNT_BIG(*) FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id)
            THROW 50214, 'Post-check: the row population changed.', 1;
        IF EXISTS (SELECT 1 FROM val_rl.Fact_EdgeRanking t JOIN val_rl.vw_GlossRankStage s
                     ON s.dataset_id = @dataset_id AND t.dataset_id = @dataset_id AND t.mode_id = s.mode_id AND t.origin_station_id = s.origin_station_id AND t.dest_station_id = s.dest_station_id
                    AND ISNULL(t.day_code, '~') = ISNULL(s.day_code, '~') AND ISNULL(t.slot_id, -1) = ISNULL(s.slot_id, -1) AND t.kpi_id = s.kpi_id
                   WHERE ISNULL(t.gloss_alpha, -1e300) <> ISNULL(s.gloss_alpha, -1e300) OR ISNULL(t.gloss_alpha_rnk, -1) <> ISNULL(s.gloss_alpha_rnk, -1))
            THROW 50215, 'Post-check: the stored GloSS columns differ from the staged values.', 1;
        IF EXISTS (SELECT 1 FROM (SELECT dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, kpi_value, norm_weight, sorted_rnk, alpha, alpha_rnk
                                  FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id
                                  EXCEPT
                                  SELECT dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, kpi_value, norm_weight, sorted_rnk, alpha, alpha_rnk
                                  FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) x)
            THROW 50216, 'Post-check: a column other than the GloSS columns changed.', 1;
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH;

    SELECT 'gloss_rank_reload' AS frame, @dataset_id AS dataset_id,
           (SELECT COUNT_BIG(*) FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id) AS rows_stored,
           (SELECT COUNT_BIG(*) FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) AS rows_backed_up,
           (SELECT COUNT_BIG(*) FROM val_rl.Fact_EdgeRanking t JOIN val_rl.Bak_gloss_EdgeRanking b
                ON b.dataset_id = t.dataset_id AND b.mode_id = t.mode_id AND b.origin_station_id = t.origin_station_id AND b.dest_station_id = t.dest_station_id
               AND ISNULL(b.day_code, '~') = ISNULL(t.day_code, '~') AND ISNULL(b.slot_id, -1) = ISNULL(t.slot_id, -1) AND b.kpi_id = t.kpi_id
               WHERE t.dataset_id = @dataset_id AND ISNULL(b.gloss_alpha_rnk, -1) <> ISNULL(t.gloss_alpha_rnk, -1)) AS rank_rows_changed;
END;
GO

DROP PROCEDURE IF EXISTS val_rl.usp_restore_gloss_rank;
GO
CREATE PROCEDURE val_rl.usp_restore_gloss_rank @dataset_id VARCHAR(10)
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id)
        THROW 50201, 'Unknown dataset_id.', 1;
    IF EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id AND is_frozen = 1)
        THROW 50202, 'Dataset is frozen legacy (nbt19) and is never recomputed.', 1;
    IF @dataset_id NOT IN ('nbt20', 'nbt21', 'nbt22', 'nbt23', 'nbt24', 'nbt25')
        THROW 50203, 'Unsupported dataset: the GloSS ranking-only reload covers nbt20-nbt25.', 1;
    IF OBJECT_ID('val_rl.Bak_gloss_EdgeRanking', 'U') IS NULL
        THROW 50217, 'No backup (val_rl.Bak_gloss_EdgeRanking) - nothing to restore.', 1;
    IF NOT EXISTS (SELECT 1 FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id)
        THROW 50217, 'No backup of this dataset - nothing to restore.', 1;

    BEGIN TRY
        BEGIN TRANSACTION;
        DELETE FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id;
        INSERT INTO val_rl.Fact_EdgeRanking SELECT * FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id;
        IF (SELECT COUNT_BIG(*) FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id) <> (SELECT COUNT_BIG(*) FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id)
           OR EXISTS (SELECT 1 FROM (SELECT * FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id EXCEPT SELECT * FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) x)
           OR EXISTS (SELECT 1 FROM (SELECT * FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id EXCEPT SELECT * FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id) x)
            THROW 50218, 'Post-check: the restored rows differ from the backup.', 1;
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH;

    SELECT 'gloss_rank_restore' AS frame, @dataset_id AS dataset_id,
           (SELECT COUNT_BIG(*) FROM val_rl.Fact_EdgeRanking WHERE dataset_id = @dataset_id) AS rows_stored,
           (SELECT COUNT_BIG(*) FROM val_rl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) AS rows_backed_up;
END;
GO
