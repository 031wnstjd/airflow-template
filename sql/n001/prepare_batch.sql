/*
[용도]
- step 1(workorder 조회) + step 2(분석 파라미터 생성)를 하나의 트랜잭션으로 처리한다.
- XCom으로 workorder 목록을 넘기지 않고, DB에 batch_id 기준으로 물리화하는 핵심 SQL이다.

[입력 bind]
- :analysis_code
- :batch_id
- :run_id
- :workorder_limit

[실무 수정 포인트]
- eligible_workorders CTE의 필터 조건
- 파라미터 생성 로직(aggregation_window, aggregation_method 등)
- workorder 플래그 컬럼명/상태값
*/
DECLARE
BEGIN
  /*
  1) 이번 batch에 해당하는 분석 파라미터를 생성/갱신한다.
     - 동일 workorder 재실행 시에도 안전하도록 MERGE를 사용한다.
  */
  MERGE INTO {{ target_schema }}.analysis_parameter tgt
  USING (
    WITH eligible_workorders AS (
      /*
      step 1: 이번 실행에서 처리할 대상 workorder를 선별한다.
      실무에서는 우선순위, 시간 범위, 테넌트, 설비 그룹 조건 등을 여기에 추가한다.
      */
      SELECT
        wo.workorder_id,
        wo.asset_id,
        wo.requested_at
      FROM {{ source_schema }}.workorder wo
      WHERE wo.analysis_code = :analysis_code
        AND wo.param_created_yn = 'N'
        AND wo.status = 'READY'
        AND ROWNUM <= :workorder_limit
    )
    /*
    step 2: 실제 분석 파라미터 row shape를 만든다.
    아래 하드코딩 값은 예시이며, 실무에서는 CASE / JOIN / 함수 호출로 구체화한다.
    */
    SELECT
      :batch_id AS batch_id,
      :analysis_code AS analysis_code,
      :run_id AS run_id,
      ew.workorder_id,
      ew.asset_id,
      ew.requested_at AS base_ts,
      '24H' AS aggregation_window,
      'AVG' AS aggregation_method
    FROM eligible_workorders ew
  ) src
  ON (tgt.analysis_code = src.analysis_code AND tgt.workorder_id = src.workorder_id)
  WHEN MATCHED THEN UPDATE SET
    tgt.batch_id = src.batch_id,
    tgt.run_id = src.run_id,
    tgt.asset_id = src.asset_id,
    tgt.base_ts = src.base_ts,
    tgt.aggregation_window = src.aggregation_window,
    tgt.aggregation_method = src.aggregation_method,
    tgt.updated_at = SYSTIMESTAMP
  WHEN NOT MATCHED THEN INSERT (
    batch_id,
    analysis_code,
    run_id,
    workorder_id,
    asset_id,
    base_ts,
    aggregation_window,
    aggregation_method,
    created_at,
    updated_at
  ) VALUES (
    src.batch_id,
    src.analysis_code,
    src.run_id,
    src.workorder_id,
    src.asset_id,
    src.base_ts,
    src.aggregation_window,
    src.aggregation_method,
    SYSTIMESTAMP,
    SYSTIMESTAMP
  );

  /*
  2) 파라미터 생성에 성공한 workorder만 완료 플래그를 갱신한다.
     - EXISTS 조건으로 실제 analysis_parameter 생성 여부를 다시 확인한다.
  */
  UPDATE {{ source_schema }}.workorder wo
     SET wo.param_created_yn = 'Y',
         wo.param_batch_id = :batch_id,
         wo.param_created_at = SYSTIMESTAMP,
         wo.updated_at = SYSTIMESTAMP
   WHERE wo.analysis_code = :analysis_code
     AND wo.param_created_yn = 'N'
     AND EXISTS (
       SELECT 1
       FROM {{ target_schema }}.analysis_parameter p
       WHERE p.analysis_code = :analysis_code
         AND p.batch_id = :batch_id
         AND p.workorder_id = wo.workorder_id
     );
END;
