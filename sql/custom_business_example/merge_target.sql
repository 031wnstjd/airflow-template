/*
[용도]
- business rule 적용 후 최종 파라미터를 기준으로 결과 테이블을 MERGE 한다.
- aggregation_method 값에 따라 score 집계 방식이 달라지는 예시를 보여준다.
*/
MERGE INTO {{ target_schema }}.analysis_result tgt
USING (
  SELECT
    p.batch_id,
    p.analysis_code,
    p.workorder_id,
    p.asset_id,
    CASE
      WHEN MAX(CASE WHEN p.aggregation_method = 'MAX' THEN 1 ELSE 0 END) = 1 THEN MAX(m.measure_value)
      WHEN MAX(CASE WHEN p.aggregation_method = 'MIN' THEN 1 ELSE 0 END) = 1 THEN MIN(m.measure_value)
      ELSE AVG(m.measure_value)
    END AS score,
    MIN(m.measure_ts) AS window_start_at,
    MAX(m.measure_ts) AS window_end_at
  FROM {{ target_schema }}.analysis_parameter p
  JOIN {{ source_schema }}.measurement m
    ON m.asset_id = p.asset_id
   AND m.measure_ts BETWEEN p.base_ts - INTERVAL '7' DAY AND p.base_ts
  WHERE p.analysis_code = :analysis_code
    AND p.batch_id = :batch_id
  GROUP BY p.batch_id, p.analysis_code, p.workorder_id, p.asset_id
) src
ON (tgt.analysis_code = src.analysis_code AND tgt.workorder_id = src.workorder_id)
WHEN MATCHED THEN UPDATE SET
  tgt.batch_id = src.batch_id,
  tgt.asset_id = src.asset_id,
  tgt.score = src.score,
  tgt.window_start_at = src.window_start_at,
  tgt.window_end_at = src.window_end_at,
  tgt.updated_at = SYSTIMESTAMP
WHEN NOT MATCHED THEN INSERT (
  batch_id,
  analysis_code,
  workorder_id,
  asset_id,
  score,
  window_start_at,
  window_end_at,
  created_at,
  updated_at
) VALUES (
  src.batch_id,
  src.analysis_code,
  src.workorder_id,
  src.asset_id,
  src.score,
  src.window_start_at,
  src.window_end_at,
  SYSTIMESTAMP,
  SYSTIMESTAMP
)
