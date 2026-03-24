/*
[용도]
- N002 결과를 차트 API 요청용 파라미터 row로 변환한다.
- N001과 동일 구조지만 chart_type/series_name 등 표현 규칙을 바꿀 수 있다.
*/
MERGE INTO {{ target_schema }}.chart_parameter tgt
USING (
  SELECT
    r.batch_id,
    r.analysis_code,
    r.workorder_id,
    r.analysis_code || '_' || r.workorder_id AS chart_request_id,
    'bar' AS chart_type,
    TO_CHAR(r.window_start_at, 'YYYY-MM-DD"T"HH24:MI:SS') AS chart_from_ts,
    TO_CHAR(r.window_end_at, 'YYYY-MM-DD"T"HH24:MI:SS') AS chart_to_ts,
    r.score,
    'max-value' AS series_name
  FROM {{ target_schema }}.analysis_result r
  WHERE r.analysis_code = :analysis_code
    AND r.batch_id = :batch_id
) src
ON (tgt.chart_request_id = src.chart_request_id)
WHEN MATCHED THEN UPDATE SET
  tgt.batch_id = src.batch_id,
  tgt.chart_type = src.chart_type,
  tgt.chart_from_ts = src.chart_from_ts,
  tgt.chart_to_ts = src.chart_to_ts,
  tgt.score = src.score,
  tgt.series_name = src.series_name,
  tgt.updated_at = SYSTIMESTAMP
WHEN NOT MATCHED THEN INSERT (
  batch_id,
  analysis_code,
  workorder_id,
  chart_request_id,
  chart_type,
  chart_from_ts,
  chart_to_ts,
  score,
  series_name,
  created_at,
  updated_at
) VALUES (
  src.batch_id,
  src.analysis_code,
  src.workorder_id,
  src.chart_request_id,
  src.chart_type,
  src.chart_from_ts,
  src.chart_to_ts,
  src.score,
  src.series_name,
  SYSTIMESTAMP,
  SYSTIMESTAMP
)
