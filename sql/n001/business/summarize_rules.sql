/*
[용도]
- N001 batch 내에서 추가 파라미터 규칙이 필요한 대상을 집계한다.
- priority A 대상, risk override 대상 수를 계산한다.
*/
SELECT
  COUNT(DISTINCT CASE WHEN wo.priority_grade = 'A' THEN p.workorder_id END) AS priority_a_count,
  COUNT(DISTINCT CASE WHEN rs.risk_level = 'HIGH' THEN p.workorder_id END) AS risk_override_count
FROM {{ target_schema }}.analysis_parameter p
JOIN {{ source_schema }}.workorder wo
  ON wo.workorder_id = p.workorder_id
LEFT JOIN {{ source_schema }}.asset_risk_score rs
  ON rs.asset_id = p.asset_id
WHERE p.analysis_code = :analysis_code
  AND p.batch_id = :batch_id
