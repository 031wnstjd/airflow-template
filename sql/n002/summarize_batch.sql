/*
[용도]
- N002 batch의 workorder/parameter/chart_parameter 건수를 집계한다.
- 구조는 N001과 같고, Python 파이프라인은 이 SQL 결과만 공통으로 사용한다.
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
