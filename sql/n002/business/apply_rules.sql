/*
[용도]
- N002 VIP/야간 대상에 맞춰 aggregation rule을 변경한다.
*/
UPDATE {{ target_schema }}.analysis_parameter p
   SET p.aggregation_window = CASE
         WHEN EXISTS (
           SELECT 1
           FROM {{ source_schema }}.workorder wo
           WHERE wo.workorder_id = p.workorder_id
             AND wo.customer_tier = 'VIP'
         ) THEN '14D'
         ELSE p.aggregation_window
       END,
       p.aggregation_method = CASE
         WHEN EXISTS (
           SELECT 1
           FROM {{ source_schema }}.workorder wo
           WHERE wo.workorder_id = p.workorder_id
             AND TO_CHAR(wo.requested_at, 'HH24') BETWEEN '00' AND '05'
         ) THEN 'MIN'
         ELSE p.aggregation_method
       END,
       p.updated_at = SYSTIMESTAMP
 WHERE p.analysis_code = :analysis_code
   AND p.batch_id = :batch_id
