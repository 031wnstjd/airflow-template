/*
[용도]
- priority A 대상은 더 짧은 판단 주기와 다른 집계 로직을 쓰는 예시.
- 기본 AVG 파라미터를 MAX 기반 파라미터로 덮어쓴다.
*/
UPDATE {{ target_schema }}.analysis_parameter p
   SET p.aggregation_window = '12H',
       p.aggregation_method = 'MAX',
       p.updated_at = SYSTIMESTAMP
 WHERE p.analysis_code = :analysis_code
   AND p.batch_id = :batch_id
   AND EXISTS (
     SELECT 1
     FROM {{ source_schema }}.workorder wo
     WHERE wo.workorder_id = p.workorder_id
       AND wo.priority_grade = 'A'
   )
