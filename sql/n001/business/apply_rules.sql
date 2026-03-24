/*
[용도]
- N001 priority/risk 대상에 대해 aggregation window, method를 조정한다.
*/
UPDATE {{ target_schema }}.analysis_parameter p
   SET p.aggregation_window = CASE
         WHEN EXISTS (
           SELECT 1
           FROM {{ source_schema }}.workorder wo
           WHERE wo.workorder_id = p.workorder_id
             AND wo.priority_grade = 'A'
         ) THEN '12H'
         ELSE p.aggregation_window
       END,
       p.aggregation_method = CASE
         WHEN EXISTS (
           SELECT 1
           FROM {{ source_schema }}.asset_risk_score rs
           WHERE rs.asset_id = p.asset_id
             AND rs.risk_level = 'HIGH'
         ) THEN 'MAX'
         ELSE p.aggregation_method
       END,
       p.updated_at = SYSTIMESTAMP
 WHERE p.analysis_code = :analysis_code
   AND p.batch_id = :batch_id
