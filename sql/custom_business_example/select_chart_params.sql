/*
[용도]
- 외부 차트 API 호출 대상 조회.
- custom example DAG도 마지막 publish 단계는 공통 pipeline 로직을 그대로 재사용한다.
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
