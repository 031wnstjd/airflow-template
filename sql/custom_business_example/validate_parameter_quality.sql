/*
[용도]
- 중간 business task들을 모두 적용한 뒤, 파라미터 품질을 검증한다.
- 잘못된 파라미터가 있으면 merge 단계로 넘어가기 전에 task 실패로 막는다.
*/
SELECT
  SUM(CASE WHEN p.base_ts IS NULL THEN 1 ELSE 0 END) AS missing_base_ts_count,
  SUM(CASE WHEN p.aggregation_method NOT IN ('AVG', 'MAX', 'MIN') THEN 1 ELSE 0 END) AS invalid_parameter_count
FROM {{ target_schema }}.analysis_parameter p
WHERE p.analysis_code = :analysis_code
  AND p.batch_id = :batch_id
