/*
[용도]
- N002 분석의 step 1(workorder 조회) + step 2(파라미터 생성)를 한 번에 처리한다.
- N001과 같은 템플릿 구조를 유지하되, 파라미터 생성 규칙만 다르게 가져간다.

[실무 수정 포인트]
- priority_grade 기반 기간 결정 로직
- 대상 선별 조건 / 상태값
- workorder 플래그 컬럼명
*/
DECLARE
BEGIN
  /*
  1) N002 전용 파라미터 로직으로 analysis_parameter를 생성/갱신한다.
  */
  MERGE INTO {{ target_schema }}.analysis_parameter tgt
  USING (
    WITH eligible_workorders AS (
      /*
      이번 실행에서 아직 파라미터가 생성되지 않은 READY 대상만 읽는다.
      */
      SELECT
        wo.workorder_id,
        wo.asset_id,
        wo.requested_at,
        wo.priority_grade
      FROM {{ source_schema }}.workorder wo
      WHERE wo.analysis_code = :analysis_code
        AND wo.param_created_yn = 'N'
        AND wo.status = 'READY'
        AND ROWNUM <= :workorder_limit
    )
    SELECT
      :batch_id AS batch_id,
      :analysis_code AS analysis_code,
      :run_id AS run_id,
      ew.workorder_id,
      ew.asset_id,
      ew.requested_at AS base_ts,
      CASE WHEN ew.priority_grade = 'A' THEN '7D' ELSE '3D' END AS aggregation_window,
      'MAX' AS aggregation_method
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
  2) 실제 생성된 대상에 한해서만 workorder 완료 플래그를 갱신한다.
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
