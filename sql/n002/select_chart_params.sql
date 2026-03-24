/*
[용도]
- N002 batch에 대해 외부 차트 API 호출 대상 목록을 조회한다.
- ORDER BY chart_request_id로 두면 로그/재처리 시 요청 순서를 안정적으로 추적하기 쉽다.
*/
SELECT
  cp.chart_request_id,
  cp.workorder_id,
  cp.chart_type,
  cp.chart_from_ts,
  cp.chart_to_ts,
  cp.score,
  cp.series_name
FROM {{ target_schema }}.chart_parameter cp
WHERE cp.analysis_code = :analysis_code
  AND cp.batch_id = :batch_id
ORDER BY cp.chart_request_id
