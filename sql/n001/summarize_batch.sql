/*
[용도]
- 현재 batch_id 기준으로 준비된 건수를 집계한다.
- Python 코드에서는 이 결과를 XCom용 작은 메타데이터로만 사용한다.

[반환 컬럼]
- workorder_count: 대상 workorder 수
- parameter_count: 분석 파라미터 row 수
- chart_parameter_count: 차트 파라미터 row 수
*/
SELECT
  COUNT(DISTINCT p.workorder_id) AS workorder_count,
  COUNT(*) AS parameter_count,
  (
    /* 차트 파라미터는 별도 단계에서 생성되므로 서브쿼리로 함께 집계한다. */
    SELECT COUNT(*)
    FROM {{ target_schema }}.chart_parameter cp
    WHERE cp.analysis_code = :analysis_code
      AND cp.batch_id = :batch_id
  ) AS chart_parameter_count
FROM {{ target_schema }}.analysis_parameter p
WHERE p.analysis_code = :analysis_code
  AND p.batch_id = :batch_id
