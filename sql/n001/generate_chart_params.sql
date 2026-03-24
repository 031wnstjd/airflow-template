/*
[용도]
- 분석 결과를 외부 차트 API가 이해할 수 있는 요청 파라미터 단위로 변환한다.
- chart_request_id는 동일 요청 재호출 시 추적/중복방지 키로 활용할 수 있다.
*/
MERGE INTO {{ target_schema }}.chart_parameter tgt
USING (
  /*
  차트 한 건당 필요한 표시 타입, 시간 범위, 시리즈명 등을 만든다.
  */
  SELECT
    r.batch_id,
    r.analysis_code,
    r.workorder_id,
    r.analysis_code || '_' || r.workorder_id AS chart_request_id,
    'line' AS chart_type,
    TO_CHAR(r.window_start_at, 'YYYY-MM-DD"T"HH24:MI:SS') AS chart_from_ts,
    TO_CHAR(r.window_end_at, 'YYYY-MM-DD"T"HH24:MI:SS') AS chart_to_ts,
    r.score,
    'analysis-score' AS series_name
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
