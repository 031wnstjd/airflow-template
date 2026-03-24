"""분석 DAG의 실제 업무 로직을 담는 파이프라인 함수 모음.

이 모듈의 책임은 다음과 같다.
- DAG task 함수가 호출할 순수 업무 단계 제공
- SQL 렌더링 / bind 변수 생성 / Repository 호출 순서를 표준화
- Airflow XCom에는 작은 메타데이터만 남기고, 실제 데이터는 DB에서 다시 조회하도록 유지

주의:
- 이 모듈은 현재 OracleRepository 기준으로 작성되어 있다.
- 향후 분석별로 Postgres를 함께 써야 하면 Repository 생성 부분만 분기하도록 확장하면 된다.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any

from airflow_template.integrations.chart_api import ChartApiClient
from airflow_template.core.config import build_sql_template_context
from airflow_template.core.contracts import AnalysisConfig, BatchContext
from airflow_template.integrations.repositories.oracle import OracleRepository
from airflow_template.core.runtime import build_bind_variables, to_jsonable_record
from airflow_template.core.sql import render_sql


def prepare_batch(config: AnalysisConfig, context: Mapping[str, Any]) -> BatchContext:
    """배치 준비 단계.

    하는 일:
    1. workorder 목록을 선별한다.
    2. 분석 파라미터를 생성/갱신한다.
    3. workorder의 파라미터 생성 완료 플래그를 갱신한다.
    4. downstream task가 쓸 최소 메타데이터(batch_id, count 등)만 반환한다.

    왜 step1 + step2를 합쳤나?
    - workorder 목록 자체를 XCom으로 넘기지 않기 위해서다.
    - 선별과 파라미터 생성, 플래그 갱신을 하나의 DB 트랜잭션 단위로 다루기 위해서다.
    """
    # 실행 시점의 run_id / logical_date / batch_id를 표준 bind 변수로 만든다.
    binds = build_bind_variables(config, context)
    # SQL 템플릿에서 schema/table prefix를 렌더링할 수 있도록 context를 합친다.
    sql_context = build_sql_template_context(config, binds)
    repo = OracleRepository(config.oracle_conn_id)

    # step1 + step2를 하나의 SQL로 처리한다.
    repo.execute(render_sql(config.sql.prepare_batch, sql_context), binds)
    # 같은 batch_id 기준으로 실제 생성 건수를 다시 집계한다.
    summary = repo.fetch_one(render_sql(config.sql.summarize_batch, sql_context), binds)

    # XCom에는 작은 요약 정보만 넣는다.
    return {
        "analysis_code": config.analysis_code,
        "batch_id": binds["batch_id"],
        "run_id": binds["run_id"],
        "logical_date": binds["logical_date"],
        "data_interval_start": binds["data_interval_start"],
        "data_interval_end": binds["data_interval_end"],
        "workorder_count": int(summary.get("workorder_count", 0)),
        "parameter_count": int(summary.get("parameter_count", 0)),
        "target_affected_rows": 0,
        "chart_parameter_count": int(summary.get("chart_parameter_count", 0)),
        "chart_request_count": 0,
        "api_batch_count": 0,
        "finalized": False,
    }


def merge_target(config: AnalysisConfig, context: Mapping[str, Any], batch: BatchContext) -> BatchContext:
    """분석 파라미터를 기반으로 타겟 결과 테이블을 갱신한다.

    보통 여기서는 다음 작업이 들어간다.
    - 원천 데이터 집계/가공
    - 결과 score 계산
    - 타겟 테이블 MERGE INTO
    """
    # 파라미터가 하나도 없으면 무의미한 SQL 실행을 건너뛴다.
    if int(batch.get("parameter_count", 0)) == 0:
        return {**batch, "target_affected_rows": 0}

    binds = build_bind_variables(config, context, batch)
    sql_context = build_sql_template_context(config, binds)
    affected_rows = OracleRepository(config.oracle_conn_id).execute(
        render_sql(config.sql.merge_target, sql_context),
        binds,
    )
    # 후속 finalize 단계에서 사용할 수 있도록 영향 row 수를 남긴다.
    return {**batch, "target_affected_rows": int(affected_rows)}


def generate_chart_params(
    config: AnalysisConfig,
    context: Mapping[str, Any],
    batch: BatchContext,
) -> BatchContext:
    """차트 생성용 파라미터 테이블을 준비한다.

    보통 여기서는:
    - 결과 테이블을 읽어 차트 요청 단위로 가공
    - chart_request_id 같은 idempotency key 생성
    - 외부 API 호출에 필요한 shape로 파라미터 테이블 적재
    """
    if int(batch.get("parameter_count", 0)) == 0:
        return {**batch, "chart_parameter_count": 0}

    binds = build_bind_variables(config, context, batch)
    sql_context = build_sql_template_context(config, binds)
    repo = OracleRepository(config.oracle_conn_id)
    repo.execute(render_sql(config.sql.generate_chart_params, sql_context), binds)
    # chart parameter 수는 downstream API 호출 chunk 계산의 기준이 된다.
    summary = repo.fetch_one(render_sql(config.sql.summarize_batch, sql_context), binds)

    return {
        **batch,
        "chart_parameter_count": int(summary.get("chart_parameter_count", 0)),
    }


def publish_charts(config: AnalysisConfig, context: Mapping[str, Any], batch: BatchContext) -> BatchContext:
    """차트 파라미터를 조회해 외부 차트 API를 호출한다.

    동작 방식:
    - Oracle에서 batch_id 기준으로 차트 요청 대상 조회
    - fetchmany 기반 스트리밍으로 메모리 사용량을 제어
    - chart_api.batch_size 단위로 외부 API 호출
    """
    if int(batch.get("chart_parameter_count", 0)) == 0:
        return {**batch, "chart_request_count": 0, "api_batch_count": 0}

    binds = build_bind_variables(config, context, batch)
    sql_context = build_sql_template_context(config, binds)
    sql = render_sql(config.sql.select_chart_params, sql_context)
    repo = OracleRepository(config.oracle_conn_id)
    client = ChartApiClient(config.chart_api)

    # chunk는 실제 API 한 번에 보낼 payload 단위다.
    chunk: list[dict[str, Any]] = []
    total_requests = 0
    batch_requests = 0

    for row in repo.iter_records(sql, binds, arraysize=config.chart_fetch_size):
        # Decimal/datetime 같은 타입을 JSON 직렬화 가능한 형태로 정규화한다.
        chunk.append(to_jsonable_record(row))
        if len(chunk) >= config.chart_api.batch_size:
            batch_requests += 1
            total_requests += len(chunk)
            client.send(_build_api_payload(config.analysis_code, batch, batch_requests, chunk))
            chunk = []

    # 마지막에 남은 tail chunk도 반드시 전송한다.
    if chunk:
        batch_requests += 1
        total_requests += len(chunk)
        client.send(_build_api_payload(config.analysis_code, batch, batch_requests, chunk))

    return {
        **batch,
        "chart_request_count": total_requests,
        "api_batch_count": batch_requests,
    }


def finalize_batch(config: AnalysisConfig, context: Mapping[str, Any], batch: BatchContext) -> BatchContext:
    """배치 종료 상태를 최종 마감한다.

    여기서는 주로:
    - 최종 status(PUBLISHED/EMPTY 등) 반영
    - 결과 건수 / API 호출 건수 저장
    - finalized_at 업데이트
    를 수행한다.
    """
    binds = build_bind_variables(config, context, batch)
    sql_context = build_sql_template_context(config, binds)
    OracleRepository(config.oracle_conn_id).execute(render_sql(config.sql.finalize_batch, sql_context), binds)
    return {**batch, "finalized": True}


def _build_api_payload(
    analysis_code: str,
    batch: BatchContext,
    sequence: int,
    items: Iterable[dict[str, Any]],
) -> dict[str, Any]:
    """차트 API 요청 payload를 표준 형태로 만든다.

    sequence를 넣는 이유:
    - 동일 batch 내 여러 번 API를 호출할 때 호출 순서를 추적하기 쉽다.
    - API 서버 로그와 Airflow 로그를 대조하기 쉽다.
    """
    return {
        "analysisCode": analysis_code,
        "batchId": batch["batch_id"],
        "runId": batch["run_id"],
        "requestSequence": sequence,
        "items": list(items),
    }
