/*
[용도]
- 분석 파라미터를 기반으로 실제 결과 테이블을 MERGE 한다.
- 재실행/재처리를 고려해 INSERT 대신 MERGE 패턴을 유지한다.

[실무 수정 포인트]
- source_schema.measurement 조인 조건
- 집계 함수(AVG, MAX, MIN 등)
- 결과 컬럼(score 외 파생지표)
*/
MERGE INTO {{ target_schema }}.analysis_result tgt
USING (
  /*
  파라미터로 지정된 자산/시간 범위를 기준으로 원천 측정값을 집계한다.
  */
  SELECT
    p.batch_id,
    p.analysis_code,
    p.workorder_id,
    p.asset_id,
    AVG(m.measure_value) AS score,
    MIN(m.measure_ts) AS window_start_at,
    MAX(m.measure_ts) AS window_end_at
  FROM {{ target_schema }}.analysis_parameter p
  JOIN {{ source_schema }}.measurement m
    ON m.asset_id = p.asset_id
   AND m.measure_ts BETWEEN p.base_ts - INTERVAL '1' DAY AND p.base_ts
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
