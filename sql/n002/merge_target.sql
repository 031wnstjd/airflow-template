/*
[용도]
- N002 분석 파라미터를 기준으로 결과 테이블을 MERGE 한다.
- N002는 예시로 3일 구간에서 MAX 집계를 사용한다.
*/
MERGE INTO {{ target_schema }}.analysis_result tgt
USING (
  SELECT
    p.batch_id,
    p.analysis_code,
    p.workorder_id,
    p.asset_id,
    MAX(m.measure_value) AS score,
    MIN(m.measure_ts) AS window_start_at,
    MAX(m.measure_ts) AS window_end_at
  FROM {{ target_schema }}.analysis_parameter p
  JOIN {{ source_schema }}.measurement m
    ON m.asset_id = p.asset_id
   AND m.measure_ts BETWEEN p.base_ts - INTERVAL '3' DAY AND p.base_ts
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
