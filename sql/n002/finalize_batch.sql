/*
[용도]
- N002 batch의 최종 상태를 analysis_parameter에 반영한다.
- chart_request_count가 0이면 EMPTY, 있으면 PUBLISHED로 예시 처리한다.
*/
UPDATE {{ target_schema }}.analysis_parameter p
   SET p.final_status = CASE WHEN :chart_request_count > 0 THEN 'PUBLISHED' ELSE 'EMPTY' END,
       p.target_affected_rows = :target_affected_rows,
       p.chart_request_count = :chart_request_count,
       p.api_batch_count = :api_batch_count,
       p.finalized_at = SYSTIMESTAMP,
       p.updated_at = SYSTIMESTAMP
 WHERE p.analysis_code = :analysis_code
   AND p.batch_id = :batch_id
