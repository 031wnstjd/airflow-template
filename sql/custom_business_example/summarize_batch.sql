/*
[용도]
- custom example batch의 기본 집계용 SQL.
- 공통 pipeline 함수(prepare/generate_chart_params)가 이 파일을 재사용한다.
*/
SELECT
  COUNT(DISTINCT p.workorder_id) AS workorder_count,
  COUNT(*) AS parameter_count,
  (
    SELECT COUNT(*)
    FROM {{ target_schema }}.chart_parameter cp
    WHERE cp.analysis_code = :analysis_code
      AND cp.batch_id = :batch_id
  ) AS chart_parameter_count
FROM {{ target_schema }}.analysis_parameter p
WHERE p.analysis_code = :analysis_code
  AND p.batch_id = :batch_id
