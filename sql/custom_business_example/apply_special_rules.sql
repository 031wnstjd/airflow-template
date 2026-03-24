/*
[용도]
- 특수 override rule이 있는 대상은 파라미터를 한 번 더 수정한다.
- 예제에서는 aggregation_window를 rule_value로 덮어쓰고, 집계 함수를 MIN으로 변경한다.
*/
UPDATE {{ target_schema }}.analysis_parameter p
   SET p.aggregation_window = (
         SELECT MAX(ro.rule_value)
         FROM {{ source_schema }}.parameter_rule_override ro
         WHERE ro.workorder_id = p.workorder_id
           AND ro.rule_type = 'SPECIAL_WINDOW'
       ),
       p.aggregation_method = 'MIN',
       p.updated_at = SYSTIMESTAMP
 WHERE p.analysis_code = :analysis_code
   AND p.batch_id = :batch_id
   AND EXISTS (
     SELECT 1
     FROM {{ source_schema }}.parameter_rule_override ro
     WHERE ro.workorder_id = p.workorder_id
       AND ro.rule_type = 'SPECIAL_WINDOW'
   )
