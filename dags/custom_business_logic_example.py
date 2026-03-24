"""DagFactory만으로 표현하기 어려운 비즈니스 로직 삽입형 DAG 예제.

이 DAG는 아래 상황을 보여준다.
- 대상 workorder를 먼저 batch_id 기준으로 DB에 materialize
- 이후 priority rule / special override / quality gate 같은 task를 중간에 자유롭게 추가
- 마지막 적재/차트 단계는 기존 공통 pipeline 함수를 재사용

즉, "완전 수작업 DAG"와 "공통 유틸 재사용"의 중간 패턴 예제다.
"""

from __future__ import annotations

from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import dag, get_current_context, task

from airflow_template.analyses.custom_biz.business_logic import CustomBusinessBatchContext
from airflow_template.analyses.registry import get_business_logic
from airflow_template.core.config import load_analysis_config
from airflow_template.orchestration.pipeline import (
    finalize_batch,
    generate_chart_params,
    merge_target,
    prepare_batch,
    publish_charts,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_PATH = PROJECT_ROOT / "include" / "custom_examples" / "custom_business_logic_example.json"
CONFIG = load_analysis_config(CONFIG_PATH)
BUSINESS_LOGIC = get_business_logic(CONFIG.analysis_code)
if BUSINESS_LOGIC is None:
    raise RuntimeError(f"Missing business logic registration for {CONFIG.analysis_code}")


@dag(
    dag_id=CONFIG.dag_id,
    description=CONFIG.description,
    schedule=CONFIG.schedule,
    start_date=datetime.fromisoformat(CONFIG.start_date),
    catchup=CONFIG.catchup,
    max_active_runs=CONFIG.max_active_runs,
    dag_display_name=CONFIG.display_name,
    tags=CONFIG.tags,
    default_args={
        "owner": CONFIG.owner,
        "retries": CONFIG.retries,
        "retry_delay": timedelta(minutes=CONFIG.retry_delay_minutes),
    },
)
def custom_business_logic_example_dag():
    @task(task_id="prepare_scope_and_base_params", pool=CONFIG.oracle_pool)
    def prepare_scope_and_base_params_task() -> CustomBusinessBatchContext:
        """기본 대상과 기본 파라미터를 만든다.

        여기까지는 기존 공통 prepare_batch를 그대로 쓴다.
        이후부터가 이 예제의 핵심으로, batch_id를 기준으로 추가 task를 끼워 넣는다.
        """
        runtime_context = get_current_context()
        return {**prepare_batch(CONFIG, runtime_context)}

    @task(task_id="summarize_business_rules", pool=CONFIG.oracle_pool)
    def summarize_business_rules_task(batch: CustomBusinessBatchContext) -> CustomBusinessBatchContext:
        """현재 batch에 어떤 추가 규칙이 필요한지 요약한다."""
        runtime_context = get_current_context()
        return BUSINESS_LOGIC.summarize_rule_scope(CONFIG, runtime_context, batch)

    @task(task_id="apply_priority_rules", pool=CONFIG.oracle_pool)
    def apply_priority_rules_task(batch: CustomBusinessBatchContext) -> CustomBusinessBatchContext:
        """priority A 대상에 대해 파라미터 생성 규칙을 덮어쓴다."""
        runtime_context = get_current_context()
        return BUSINESS_LOGIC.apply_priority_rules(CONFIG, runtime_context, batch)

    @task(task_id="apply_special_override_rules", pool=CONFIG.oracle_pool)
    def apply_special_override_rules_task(batch: CustomBusinessBatchContext) -> CustomBusinessBatchContext:
        """특수 override rule 테이블이 있으면 파라미터를 한 번 더 수정한다."""
        runtime_context = get_current_context()
        return BUSINESS_LOGIC.apply_special_rules(CONFIG, runtime_context, batch)

    @task(task_id="validate_parameter_quality", pool=CONFIG.oracle_pool)
    def validate_parameter_quality_task(batch: CustomBusinessBatchContext) -> CustomBusinessBatchContext:
        """중간에 품질 검증 task를 넣어 잘못된 파라미터를 조기에 차단한다."""
        runtime_context = get_current_context()
        return BUSINESS_LOGIC.validate_parameter_quality(CONFIG, runtime_context, batch)

    @task(task_id="merge_target_table", pool=CONFIG.oracle_pool)
    def merge_target_table_task(batch: CustomBusinessBatchContext) -> CustomBusinessBatchContext:
        runtime_context = get_current_context()
        return merge_target(CONFIG, runtime_context, batch)

    @task(task_id="generate_chart_params", pool=CONFIG.oracle_pool)
    def generate_chart_params_task(batch: CustomBusinessBatchContext) -> CustomBusinessBatchContext:
        runtime_context = get_current_context()
        return generate_chart_params(CONFIG, runtime_context, batch)

    @task(task_id="publish_charts", pool=CONFIG.http_pool)
    def publish_charts_task(batch: CustomBusinessBatchContext) -> CustomBusinessBatchContext:
        runtime_context = get_current_context()
        return publish_charts(CONFIG, runtime_context, batch)

    @task(task_id="finalize_batch_status", pool=CONFIG.oracle_pool)
    def finalize_batch_status_task(batch: CustomBusinessBatchContext) -> CustomBusinessBatchContext:
        runtime_context = get_current_context()
        return finalize_batch(CONFIG, runtime_context, batch)

    prepared = prepare_scope_and_base_params_task()
    summarized = summarize_business_rules_task(prepared)
    priority_applied = apply_priority_rules_task(summarized)
    special_applied = apply_special_override_rules_task(priority_applied)
    validated = validate_parameter_quality_task(special_applied)
    merged = merge_target_table_task(validated)
    charted = generate_chart_params_task(merged)
    published = publish_charts_task(charted)
    finalize_batch_status_task(published)


custom_business_logic_example = custom_business_logic_example_dag()
