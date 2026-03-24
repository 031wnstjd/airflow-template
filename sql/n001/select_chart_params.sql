/*
[용도]
- 외부 차트 API 호출 직전에 batch_id 기준으로 요청 대상을 읽는다.
- publish_charts 단계에서는 이 결과를 fetchmany로 나눠 읽고 API에 chunk 전송한다.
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
