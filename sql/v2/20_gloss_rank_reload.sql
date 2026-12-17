-- ============================================================
-- 20_gloss_rank_reload.sql — RANKING-ONLY RELOAD of the GloSS columns of tfl.Fact_EdgeRanking (nbt20-nbt25), with backup and restore.
--
-- WHY: the direct-convolution correction changes gloss_alpha and GloSS policy B changes gloss_alpha_rnk (docs: ai-system I6D1-gloss-*). Nothing else of
-- the Gold layer changes. tfl.usp_load_gold would delete and reload KPIs, line edges, rankings, communities and dendrograms of the whole dataset; this
-- procedure UPDATEs exactly two columns of the existing ranking rows and refuses to run unless every other column and the row population are unchanged.
--
--   Flow:  compute_gold gloss_rank_policy=True   -> stg_gold_ranking   (Demand and distance, kpi 4, 5, 6)
--          compute_gold mode=service gloss_rank_policy=True -> stg_svc_ranking (Service, kpi 7)
--          confirm the staged row count THROUGH THE SQL ENDPOINT (it can serve the previous snapshot of an overwritten table), then
--          EXEC tfl.usp_reload_gloss_rank '<ds>', <expected staged rows>      (once per dataset)
--   Revert: EXEC tfl.usp_restore_gloss_rank '<ds>'   (restores the dataset's ranking rows from tfl.Bak_gloss_EdgeRanking)
--
-- Written columns: gloss_alpha, gloss_alpha_rnk. Never written: kpi_value, norm_weight, sorted_rnk, alpha, alpha_rnk, the row keys, any other table.
-- Refused: nbt19 (frozen legacy, never recomputed), any dataset other than nbt20-nbt25, a staging that is missing, duplicated, differently sized than
-- @expected_rows or than the stored population, has a NULL rank for a non-NULL alpha, or whose kpi_value / norm_weight / alpha differ from the stored rows.
-- Backup: tfl.Bak_gloss_EdgeRanking holds the ORIGINAL rows of each dataset, taken once (never overwritten, so a repeated reload keeps the original),
-- verified complete (count and EXCEPT both ways) before the first change. The update and its post-checks run in one transaction (all or nothing).
-- The staged ranks are read through tfl.vw_GlossRankStage (a view over the two lakehouse staging tables): Fabric Warehouse cannot mix a #temp table with
-- permanent tables in one query (error 15816), so there is no temp table. Error numbers 50201-50219. The validation twin (20b_gloss_rank_reload_validation.sql, schema val_rl) carries the same text; the repository test
-- scripts/test_gloss_rank_reload_contract.py fails if the two differ outside the marked staging block.
-- ============================================================

-- <<STAGE-SOURCE>>
DROP VIEW IF EXISTS tfl.vw_GlossRankStage;
GO
CREATE VIEW tfl.vw_GlossRankStage AS
SELECT dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, kpi_value, norm_weight, alpha, gloss_alpha, gloss_alpha_rnk
FROM transit_lh.dbo.stg_gold_ranking
UNION ALL
SELECT dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, kpi_value, norm_weight, alpha, gloss_alpha, gloss_alpha_rnk
FROM transit_lh.dbo.stg_svc_ranking WHERE kpi_id = 7;
GO
-- <<END-STAGE-SOURCE>>

DROP PROCEDURE IF EXISTS tfl.usp_reload_gloss_rank;
GO
CREATE PROCEDURE tfl.usp_reload_gloss_rank @dataset_id VARCHAR(10), @expected_rows BIGINT
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id)
        THROW 50201, 'Unknown dataset_id.', 1;
    IF EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id AND is_frozen = 1)
        THROW 50202, 'Dataset is frozen legacy (nbt19) and is never recomputed.', 1;
    IF @dataset_id NOT IN ('nbt20', 'nbt21', 'nbt22', 'nbt23', 'nbt24', 'nbt25')
        THROW 50203, 'Unsupported dataset: the GloSS ranking-only reload covers nbt20-nbt25.', 1;
    IF NOT EXISTS (SELECT 1 FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id)
        THROW 50204, 'The dataset has no stored ranking rows to update.', 1;


    IF (SELECT COUNT_BIG(*) FROM tfl.vw_GlossRankStage WHERE dataset_id = @dataset_id) <> @expected_rows
        THROW 50205, 'The staging does not hold the expected number of rows (check the SQL endpoint is synchronised, then pass the staged count).', 1;
    IF EXISTS (SELECT 1 FROM tfl.vw_GlossRankStage WHERE dataset_id = @dataset_id GROUP BY mode_id, origin_station_id, dest_station_id, ISNULL(day_code, '~'), ISNULL(slot_id, -1), kpi_id HAVING COUNT(*) > 1)
        THROW 50206, 'Duplicate keys in the staged ranking.', 1;
    IF EXISTS (SELECT 1 FROM tfl.vw_GlossRankStage WHERE dataset_id = @dataset_id AND gloss_alpha IS NOT NULL AND (gloss_alpha_rnk IS NULL OR gloss_alpha_rnk < 1))
        THROW 50207, 'The staging holds no policy B rank (gloss_alpha_rnk) for some row: run compute_gold with gloss_rank_policy=True first.', 1;
    IF EXISTS (SELECT 1 FROM tfl.vw_GlossRankStage WHERE dataset_id = @dataset_id AND gloss_alpha IS NULL AND gloss_alpha_rnk IS NOT NULL)
        THROW 50208, 'A staged rank without a staged gloss_alpha.', 1;
    IF (SELECT COUNT_BIG(*) FROM tfl.vw_GlossRankStage WHERE dataset_id = @dataset_id) <> (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id)
        THROW 50209, 'The staged population differs in size from the stored ranking rows.', 1;
    IF EXISTS (SELECT 1 FROM tfl.vw_GlossRankStage s WHERE s.dataset_id = @dataset_id AND NOT EXISTS (
               SELECT 1 FROM tfl.Fact_EdgeRanking t WHERE t.dataset_id = @dataset_id AND t.mode_id = s.mode_id AND t.origin_station_id = s.origin_station_id
                  AND t.dest_station_id = s.dest_station_id AND ISNULL(t.day_code, '~') = ISNULL(s.day_code, '~') AND ISNULL(t.slot_id, -1) = ISNULL(s.slot_id, -1) AND t.kpi_id = s.kpi_id))
        THROW 50210, 'A staged key is not in the stored ranking rows (the population must be identical).', 1;
    IF EXISTS (SELECT 1 FROM tfl.vw_GlossRankStage s JOIN tfl.Fact_EdgeRanking t
                 ON s.dataset_id = @dataset_id AND t.dataset_id = @dataset_id AND t.mode_id = s.mode_id AND t.origin_station_id = s.origin_station_id AND t.dest_station_id = s.dest_station_id
                AND ISNULL(t.day_code, '~') = ISNULL(s.day_code, '~') AND ISNULL(t.slot_id, -1) = ISNULL(s.slot_id, -1) AND t.kpi_id = s.kpi_id
               WHERE ISNULL(t.kpi_value, -1e300) <> ISNULL(s.kpi_value, -1e300) OR ISNULL(t.norm_weight, -1e300) <> ISNULL(s.norm_weight, -1e300)
                  OR ISNULL(t.alpha, -1e300) <> ISNULL(s.alpha, -1e300))
        THROW 50211, 'Staged kpi_value / norm_weight / alpha differ from the stored rows: the inputs are not those of the stored ranking.', 1;

    IF OBJECT_ID('tfl.Bak_gloss_EdgeRanking', 'U') IS NULL
        SELECT TOP 0 * INTO tfl.Bak_gloss_EdgeRanking FROM tfl.Fact_EdgeRanking;
    IF NOT EXISTS (SELECT 1 FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id)
    BEGIN
        INSERT INTO tfl.Bak_gloss_EdgeRanking SELECT * FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id;
        IF (SELECT COUNT_BIG(*) FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) <> (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id)
           OR EXISTS (SELECT 1 FROM (SELECT * FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id EXCEPT SELECT * FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id) x)
           OR EXISTS (SELECT 1 FROM (SELECT * FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id EXCEPT SELECT * FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) x)
        BEGIN
            DELETE FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id;
            THROW 50212, 'The backup of the ranking rows is not complete: it was removed, nothing was changed.', 1;
        END;
    END
    ELSE IF (SELECT COUNT_BIG(*) FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) <> (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id)
        THROW 50213, 'The existing backup of this dataset differs in size from the stored rows: restore or investigate before reloading.', 1;

    BEGIN TRY
        BEGIN TRANSACTION;
        UPDATE t
        SET gloss_alpha = s.gloss_alpha, gloss_alpha_rnk = s.gloss_alpha_rnk
        FROM tfl.Fact_EdgeRanking t
        JOIN tfl.vw_GlossRankStage s
          ON s.dataset_id = @dataset_id AND t.dataset_id = @dataset_id AND t.mode_id = s.mode_id AND t.origin_station_id = s.origin_station_id AND t.dest_station_id = s.dest_station_id
         AND ISNULL(t.day_code, '~') = ISNULL(s.day_code, '~') AND ISNULL(t.slot_id, -1) = ISNULL(s.slot_id, -1) AND t.kpi_id = s.kpi_id
        WHERE t.dataset_id = @dataset_id;
        IF (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id) <> (SELECT COUNT_BIG(*) FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id)
            THROW 50214, 'Post-check: the row population changed.', 1;
        IF EXISTS (SELECT 1 FROM tfl.Fact_EdgeRanking t JOIN tfl.vw_GlossRankStage s
                     ON s.dataset_id = @dataset_id AND t.dataset_id = @dataset_id AND t.mode_id = s.mode_id AND t.origin_station_id = s.origin_station_id AND t.dest_station_id = s.dest_station_id
                    AND ISNULL(t.day_code, '~') = ISNULL(s.day_code, '~') AND ISNULL(t.slot_id, -1) = ISNULL(s.slot_id, -1) AND t.kpi_id = s.kpi_id
                   WHERE ISNULL(t.gloss_alpha, -1e300) <> ISNULL(s.gloss_alpha, -1e300) OR ISNULL(t.gloss_alpha_rnk, -1) <> ISNULL(s.gloss_alpha_rnk, -1))
            THROW 50215, 'Post-check: the stored GloSS columns differ from the staged values.', 1;
        IF EXISTS (SELECT 1 FROM (SELECT dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, kpi_value, norm_weight, sorted_rnk, alpha, alpha_rnk
                                  FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id
                                  EXCEPT
                                  SELECT dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id, kpi_value, norm_weight, sorted_rnk, alpha, alpha_rnk
                                  FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) x)
            THROW 50216, 'Post-check: a column other than the GloSS columns changed.', 1;
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH;

    SELECT 'gloss_rank_reload' AS frame, @dataset_id AS dataset_id,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id) AS rows_stored,
           (SELECT COUNT_BIG(*) FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) AS rows_backed_up,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeRanking t JOIN tfl.Bak_gloss_EdgeRanking b
                ON b.dataset_id = t.dataset_id AND b.mode_id = t.mode_id AND b.origin_station_id = t.origin_station_id AND b.dest_station_id = t.dest_station_id
               AND ISNULL(b.day_code, '~') = ISNULL(t.day_code, '~') AND ISNULL(b.slot_id, -1) = ISNULL(t.slot_id, -1) AND b.kpi_id = t.kpi_id
               WHERE t.dataset_id = @dataset_id AND ISNULL(b.gloss_alpha_rnk, -1) <> ISNULL(t.gloss_alpha_rnk, -1)) AS rank_rows_changed;
END;
GO

DROP PROCEDURE IF EXISTS tfl.usp_restore_gloss_rank;
GO
CREATE PROCEDURE tfl.usp_restore_gloss_rank @dataset_id VARCHAR(10)
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id)
        THROW 50201, 'Unknown dataset_id.', 1;
    IF EXISTS (SELECT 1 FROM tfl.Dim_Dataset WHERE dataset_id = @dataset_id AND is_frozen = 1)
        THROW 50202, 'Dataset is frozen legacy (nbt19) and is never recomputed.', 1;
    IF @dataset_id NOT IN ('nbt20', 'nbt21', 'nbt22', 'nbt23', 'nbt24', 'nbt25')
        THROW 50203, 'Unsupported dataset: the GloSS ranking-only reload covers nbt20-nbt25.', 1;
    IF OBJECT_ID('tfl.Bak_gloss_EdgeRanking', 'U') IS NULL
        THROW 50217, 'No backup (tfl.Bak_gloss_EdgeRanking) - nothing to restore.', 1;
    IF NOT EXISTS (SELECT 1 FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id)
        THROW 50217, 'No backup of this dataset - nothing to restore.', 1;

    BEGIN TRY
        BEGIN TRANSACTION;
        DELETE FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id;
        INSERT INTO tfl.Fact_EdgeRanking SELECT * FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id;
        IF (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id) <> (SELECT COUNT_BIG(*) FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id)
           OR EXISTS (SELECT 1 FROM (SELECT * FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id EXCEPT SELECT * FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) x)
           OR EXISTS (SELECT 1 FROM (SELECT * FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id EXCEPT SELECT * FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id) x)
            THROW 50218, 'Post-check: the restored rows differ from the backup.', 1;
        COMMIT TRANSACTION;
    END TRY
    BEGIN CATCH
        IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION;
        THROW;
    END CATCH;

    SELECT 'gloss_rank_restore' AS frame, @dataset_id AS dataset_id,
           (SELECT COUNT_BIG(*) FROM tfl.Fact_EdgeRanking WHERE dataset_id = @dataset_id) AS rows_stored,
           (SELECT COUNT_BIG(*) FROM tfl.Bak_gloss_EdgeRanking WHERE dataset_id = @dataset_id) AS rows_backed_up;
END;
GO
