/*
[용도]
- N002 파라미터 규칙 적용 후 품질 검증을 수행한다.
*/
SELECT
  SUM(CASE WHEN p.aggregation_method IS NULL THEN 1 ELSE 0 END) AS missing_method_count,
  SUM(CASE WHEN p.aggregation_method NOT IN ('AVG', 'MAX', 'MIN') THEN 1 ELSE 0 END) AS invalid_parameter_count
FROM {{ target_schema }}.analysis_parameter p
WHERE p.analysis_code = :analysis_code
  AND p.batch_id = :batch_id
