/*
[용도]
- 배치 종료 시 analysis_parameter row에 최종 처리 상태와 건수를 남긴다.
- 이 값은 운영 모니터링/재처리 판단 기준으로 사용할 수 있다.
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
