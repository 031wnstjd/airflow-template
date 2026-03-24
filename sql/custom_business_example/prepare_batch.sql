/*
[용도]
- custom example DAG의 시작점.
- workorder 목록을 batch_id 기준으로 materialize 하면서 기본 파라미터를 생성한다.
- 이후 priority rule / special override rule이 이 기본 파라미터를 추가 수정한다.
*/
DECLARE
BEGIN
  MERGE INTO {{ target_schema }}.analysis_parameter tgt
  USING (
    WITH eligible_workorders AS (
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
