"""분석 설정(JSON) 하나를 실제 Airflow DAG 객체 하나로 변환하는 팩토리."""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, get_current_context, task

from airflow_template.core.config import load_analysis_config
from airflow_template.core.contracts import BatchContext


def build_analysis_dag(config_path: str):
    """설정 파일 경로를 받아 분석용 DAG를 동적으로 생성한다.

    이 함수의 핵심 목적은 Python DAG 파일 복붙을 없애는 것이다.
    분석별 차이는 JSON + SQL 파일로 분리하고,
    Python 쪽은 공통 구조만 유지한다.
    """
    config = load_analysis_config(Path(config_path))

    @dag(
        dag_id=config.dag_id,
        description=config.description,
        schedule=config.schedule,
        start_date=datetime.fromisoformat(config.start_date),
        catchup=config.catchup,
        max_active_runs=config.max_active_runs,
        dag_display_name=config.display_name,
        tags=config.tags,
        default_args={
            # owner/retry 정책은 분석별 config에서 주입한다.
            "owner": config.owner,
            "retries": config.retries,
            "retry_delay": timedelta(minutes=config.retry_delay_minutes),
        },
        # params는 UI/templating 레벨에서 참고할 수 있도록 남긴다.
        params={"analysis_code": config.analysis_code},
    )
    def _analysis_batch_dag():
        """DAG 내부 task 정의.

        주의:
        - 무거운 import는 parse-time 부담을 줄이기 위해 task 함수 내부로 내린다.
        - 각 task는 BatchContext(dict)를 주고받지만, 실제 대용량 데이터는 DB에 둔다.
        """

        @task(task_id="prepare_workorders_and_params", pool=config.oracle_pool)
        def prepare_workorders_and_params_task(config_path_str: str) -> BatchContext:
            """step1 + step2를 한 번에 처리하는 준비 task."""
            from airflow_template.core.config import load_analysis_config
            from airflow_template.orchestration.pipeline import prepare_batch

            runtime_context = get_current_context()
            return prepare_batch(load_analysis_config(Path(config_path_str)), runtime_context)

        @task(task_id="merge_target_table", pool=config.oracle_pool)
        def merge_target_table_task(config_path_str: str, batch: BatchContext) -> BatchContext:
            """분석 결과를 타겟 테이블에 MERGE 하는 task."""
            from airflow_template.core.config import load_analysis_config
            from airflow_template.orchestration.pipeline import merge_target

            runtime_context = get_current_context()
            return merge_target(load_analysis_config(Path(config_path_str)), runtime_context, batch)

        @task(task_id="generate_chart_params", pool=config.oracle_pool)
        def generate_chart_params_task(config_path_str: str, batch: BatchContext) -> BatchContext:
            """차트 생성용 파라미터를 준비하는 task."""
            from airflow_template.core.config import load_analysis_config
            from airflow_template.orchestration.pipeline import generate_chart_params

            runtime_context = get_current_context()
            return generate_chart_params(load_analysis_config(Path(config_path_str)), runtime_context, batch)

        @task(task_id="publish_charts", pool=config.http_pool)
        def publish_charts_task(config_path_str: str, batch: BatchContext) -> BatchContext:
            """외부 차트 API를 호출하는 task."""
            from airflow_template.core.config import load_analysis_config
            from airflow_template.orchestration.pipeline import publish_charts

            runtime_context = get_current_context()
            return publish_charts(load_analysis_config(Path(config_path_str)), runtime_context, batch)

        @task(task_id="finalize_batch_status", pool=config.oracle_pool)
        def finalize_batch_status_task(config_path_str: str, batch: BatchContext) -> BatchContext:
            """최종 상태/건수를 마감하는 task."""
            from airflow_template.core.config import load_analysis_config
            from airflow_template.orchestration.pipeline import finalize_batch

            runtime_context = get_current_context()
            return finalize_batch(load_analysis_config(Path(config_path_str)), runtime_context, batch)

        # 각 단계는 이전 단계가 만든 작은 메타데이터만 이어받는다.
        prepared = prepare_workorders_and_params_task(config_path)
        merged = merge_target_table_task(config_path, prepared)
        charted = generate_chart_params_task(config_path, merged)
        published = publish_charts_task(config_path, charted)
        finalize_batch_status_task(config_path, published)

    return _analysis_batch_dag()
