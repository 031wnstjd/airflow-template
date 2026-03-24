/*
[용도]
- batch에 포함된 대상 중 추가 business rule이 필요한 건수를 집계한다.
- 예제에서는 priority_grade와 별도 override table을 함께 사용한다.

[실무 수정 포인트]
- source_schema.parameter_rule_override 대신 실제 규칙 테이블/마스터 테이블 사용
*/
SELECT
  COUNT(DISTINCT CASE WHEN wo.priority_grade = 'A' THEN p.workorder_id END) AS priority_a_count,
  COUNT(DISTINCT CASE WHEN ro.rule_type = 'SPECIAL_WINDOW' THEN p.workorder_id END) AS special_rule_count
FROM {{ target_schema }}.analysis_parameter p
JOIN {{ source_schema }}.workorder wo
  ON wo.workorder_id = p.workorder_id
LEFT JOIN {{ source_schema }}.parameter_rule_override ro
  ON ro.workorder_id = p.workorder_id
 AND ro.rule_type = 'SPECIAL_WINDOW'
WHERE p.analysis_code = :analysis_code
  AND p.batch_id = :batch_id
