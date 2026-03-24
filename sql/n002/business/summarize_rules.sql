/*
[용도]
- N002 batch에서 VIP 대상과 야간 접수 대상을 구분한다.
*/
SELECT
  COUNT(DISTINCT CASE WHEN wo.customer_tier = 'VIP' THEN p.workorder_id END) AS vip_target_count,
  COUNT(DISTINCT CASE WHEN TO_CHAR(wo.requested_at, 'HH24') BETWEEN '00' AND '05' THEN p.workorder_id END) AS night_shift_count
FROM {{ target_schema }}.analysis_parameter p
JOIN {{ source_schema }}.workorder wo
  ON wo.workorder_id = p.workorder_id
WHERE p.analysis_code = :analysis_code
  AND p.batch_id = :batch_id
