-- 19b_gloss_rank_policy_b_verify.sql — read-only checks of the isolated policy B warehouse validation (val_pb vs the validation staging). SELECT only.
SELECT 'rows_staged' AS check_name, dataset_id, COUNT(*) AS n FROM transit_lh.dbo.stg_valpb_ranking GROUP BY dataset_id
UNION ALL SELECT 'rows_loaded_' + rank_source, dataset_id, COUNT(*) FROM val_pb.Fact_EdgeRanking GROUP BY rank_source, dataset_id;
GO
-- the stored rank equals the staged Python rank, and nothing else was altered (null-safe key; distance rows have NULL day and slot)
SELECT 'python_rank_ne_staged' AS check_name, v.dataset_id, COUNT(*) AS n
FROM val_pb.Fact_EdgeRanking v
JOIN transit_lh.dbo.stg_valpb_ranking s
  ON s.dataset_id = v.dataset_id AND s.mode_id = v.mode_id AND s.origin_station_id = v.origin_station_id AND s.dest_station_id = v.dest_station_id
 AND ISNULL(s.day_code, '~') = ISNULL(v.day_code, '~') AND ISNULL(s.slot_id, -1) = ISNULL(v.slot_id, -1) AND s.kpi_id = v.kpi_id
WHERE v.rank_source = 'python' AND (v.gloss_alpha_rnk <> s.gloss_alpha_rnk OR v.gloss_alpha_rnk IS NULL)
GROUP BY v.dataset_id;
GO
SELECT 'python_row_alpha_or_input_altered' AS check_name, v.dataset_id, COUNT(*) AS n
FROM val_pb.Fact_EdgeRanking v
JOIN transit_lh.dbo.stg_valpb_ranking s
  ON s.dataset_id = v.dataset_id AND s.mode_id = v.mode_id AND s.origin_station_id = v.origin_station_id AND s.dest_station_id = v.dest_station_id
 AND ISNULL(s.day_code, '~') = ISNULL(v.day_code, '~') AND ISNULL(s.slot_id, -1) = ISNULL(v.slot_id, -1) AND s.kpi_id = v.kpi_id
WHERE v.rank_source = 'python' AND (v.gloss_alpha <> s.gloss_alpha OR v.kpi_value <> s.kpi_value OR v.norm_weight <> s.norm_weight OR (v.alpha IS NULL AND s.alpha IS NOT NULL) OR (v.alpha IS NOT NULL AND s.alpha IS NULL))
GROUP BY v.dataset_id;
GO
SELECT 'duplicate_keys_' + rank_source AS check_name, dataset_id, COUNT(*) AS n FROM (
    SELECT dataset_id, rank_source, mode_id, origin_station_id, dest_station_id, ISNULL(day_code, '~') AS d, ISNULL(slot_id, -1) AS sl, kpi_id
    FROM val_pb.Fact_EdgeRanking GROUP BY dataset_id, rank_source, mode_id, origin_station_id, dest_station_id, ISNULL(day_code, '~'), ISNULL(slot_id, -1), kpi_id HAVING COUNT(*) > 1) x
GROUP BY rank_source, dataset_id;
GO
SELECT 'null_gloss_rank_' + rank_source AS check_name, dataset_id, COUNT(*) AS n FROM val_pb.Fact_EdgeRanking WHERE gloss_alpha_rnk IS NULL GROUP BY rank_source, dataset_id;
GO
-- information: how many stored ranks the unchanged SQL DENSE_RANK would have set differently from the Python policy B rank
SELECT 'sql_rank_ne_python_rank (rows the SQL DENSE_RANK would have overwritten)' AS check_name, p.dataset_id, COUNT(*) AS n
FROM val_pb.Fact_EdgeRanking p
JOIN val_pb.Fact_EdgeRanking q
  ON q.dataset_id = p.dataset_id AND q.mode_id = p.mode_id AND q.origin_station_id = p.origin_station_id AND q.dest_station_id = p.dest_station_id
 AND ISNULL(q.day_code, '~') = ISNULL(p.day_code, '~') AND ISNULL(q.slot_id, -1) = ISNULL(p.slot_id, -1) AND q.kpi_id = p.kpi_id AND q.rank_source = 'sql'
WHERE p.rank_source = 'python' AND p.gloss_alpha_rnk <> q.gloss_alpha_rnk
GROUP BY p.dataset_id;
GO
