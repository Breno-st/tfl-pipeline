-- ============================================================
-- 19_gloss_rank_policy_b_validation.sql — ISOLATED validation path of the GloSS policy B warehouse integration (NOT a production script).
-- Writes ONLY to the new schema val_pb of transit_wh; reads ONLY transit_lh.dbo.stg_valpb_ranking (validation staging written by
-- validate_policy_b.Notebook). It never touches tfl.* or any stg_gold_* / stg_svc_* table. The rank expression below is the one of
-- tfl.usp_load_gold (08), tfl.usp_load_service (14) and tfl.usp_load_service_nbt19 (13); scripts/test_gloss_rank_warehouse_contract.py
-- fails if the four texts differ.
-- Flow: validate_policy_b mode=stage  → transit_lh.dbo.stg_valpb_ranking (gloss_alpha_rnk = Python policy B rank)
--       EXEC val_pb.usp_load_ranking_validation '<ds>', 'python'   (stores the staged rank)
--       EXEC val_pb.usp_load_ranking_validation '<ds>', 'sql'      (the unchanged DENSE_RANK of the float alpha, for comparison)
-- ============================================================

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'val_pb')
    EXEC('CREATE SCHEMA val_pb');
GO

DROP TABLE IF EXISTS val_pb.Fact_EdgeRanking;
GO
CREATE TABLE val_pb.Fact_EdgeRanking (
    dataset_id        VARCHAR (10) NOT NULL,
    mode_id           SMALLINT     NOT NULL,
    origin_station_id VARCHAR (16) NOT NULL,
    dest_station_id   VARCHAR (16) NOT NULL,
    day_code          VARCHAR (3)  NULL,
    slot_id           SMALLINT     NULL,
    kpi_id            SMALLINT     NOT NULL,
    kpi_value         FLOAT (53)   NULL,
    norm_weight       FLOAT (53)   NULL,
    sorted_rnk        INT          NULL,
    alpha             FLOAT (53)   NULL,
    alpha_rnk         INT          NULL,
    gloss_alpha       FLOAT (53)   NULL,
    gloss_alpha_rnk   INT          NULL,
    rank_source       VARCHAR (6)  NOT NULL
);
GO

DROP PROCEDURE IF EXISTS val_pb.usp_load_ranking_validation;
GO
CREATE PROCEDURE val_pb.usp_load_ranking_validation @dataset_id VARCHAR(10), @gloss_rank_source VARCHAR(6) = 'sql'
AS
BEGIN
    IF NOT EXISTS (SELECT 1 FROM transit_lh.dbo.stg_valpb_ranking WHERE dataset_id = @dataset_id)
        THROW 50101, 'The validation staging does not contain this dataset.', 1;
    IF @gloss_rank_source NOT IN ('sql', 'python')
        THROW 50007, '@gloss_rank_source must be sql (DENSE_RANK of the float alpha, the default) or python (the GloSS policy B rank staged by compute_gold gloss_rank_policy=True).', 1;
    IF @gloss_rank_source = 'python' AND EXISTS (SELECT 1 FROM transit_lh.dbo.stg_valpb_ranking WHERE dataset_id = @dataset_id AND gloss_alpha IS NOT NULL AND gloss_alpha_rnk IS NULL)
        THROW 50008, 'The staging holds no policy B rank (gloss_alpha_rnk) for this scope — run compute_gold with gloss_rank_policy=True first.', 1;

    DELETE FROM val_pb.Fact_EdgeRanking WHERE dataset_id = @dataset_id AND rank_source = @gloss_rank_source;
    INSERT INTO val_pb.Fact_EdgeRanking (dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id,
                                      kpi_id, kpi_value, norm_weight, sorted_rnk, alpha, alpha_rnk,
                                      gloss_alpha, gloss_alpha_rnk, rank_source)
    SELECT dataset_id, mode_id, origin_station_id, dest_station_id, day_code, slot_id, kpi_id,
           kpi_value, norm_weight,
           DENSE_RANK() OVER (PARTITION BY mode_id, kpi_id, day_code, slot_id ORDER BY norm_weight DESC),
           alpha,
           CASE WHEN alpha IS NULL THEN NULL ELSE DENSE_RANK() OVER (PARTITION BY mode_id, kpi_id, day_code, slot_id, CASE WHEN alpha IS NULL THEN 0 ELSE 1 END ORDER BY alpha ASC) END,
           gloss_alpha,
           CASE WHEN @gloss_rank_source = 'python' THEN gloss_alpha_rnk
                ELSE DENSE_RANK() OVER (PARTITION BY mode_id, kpi_id, day_code, slot_id ORDER BY gloss_alpha ASC) END,
           @gloss_rank_source
    FROM transit_lh.dbo.stg_valpb_ranking WHERE dataset_id = @dataset_id;
END;
GO
