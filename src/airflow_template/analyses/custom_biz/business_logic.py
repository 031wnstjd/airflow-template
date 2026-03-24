"""커스텀 hand-written DAG 예제용 비즈니스 로직 모듈.

이 모듈은 task helper를 자유롭게 여러 개 제공하는 예시다.
즉, 모든 분석이 같은 인터페이스를 따르지 않아도 패키지 단위로 격리하면 유지보수 가능하다.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any, cast

from airflow_template.analyses.base import SqlBackedAnalysisBusinessLogic, coerce_int
from airflow_template.core.contracts import AnalysisConfig, BatchContext


class CustomBusinessBatchContext(BatchContext, total=False):
    priority_a_count: int
    special_rule_count: int
    parameter_strategy: str
    priority_rule_applied_rows: int
    special_rule_applied_rows: int
    quality_gate_passed: bool



def enrich_batch_with_rule_summary(
    batch: Mapping[str, Any],
    summary: Mapping[str, Any],
) -> CustomBusinessBatchContext:
    """rule summary 조회 결과를 batch context에 반영한다."""
    priority_a_count = coerce_int(summary.get("priority_a_count", 0))
    special_rule_count = coerce_int(summary.get("special_rule_count", 0))

    if priority_a_count > 0 and special_rule_count > 0:
        parameter_strategy = "priority-and-special"
    elif priority_a_count > 0:
        parameter_strategy = "priority-only"
    elif special_rule_count > 0:
        parameter_strategy = "special-only"
    else:
        parameter_strategy = "default"

    return cast(
        CustomBusinessBatchContext,
        {
            **batch,
            "priority_a_count": priority_a_count,
            "special_rule_count": special_rule_count,
            "parameter_strategy": parameter_strategy,
            "priority_rule_applied_rows": coerce_int(batch.get("priority_rule_applied_rows", 0)),
            "special_rule_applied_rows": coerce_int(batch.get("special_rule_applied_rows", 0)),
            "quality_gate_passed": bool(batch.get("quality_gate_passed", False)),
        },
    )



def assert_quality_gate_passed(summary: Mapping[str, Any]) -> None:
    """파라미터 품질 검증 결과를 확인하고 실패 시 예외를 발생시킨다."""
    invalid_parameter_count = coerce_int(summary.get("invalid_parameter_count", 0))
    missing_base_ts_count = coerce_int(summary.get("missing_base_ts_count", 0))

    if invalid_parameter_count or missing_base_ts_count:
        raise ValueError(
            "custom business quality gate failed: "
            f"invalid_parameter_count={invalid_parameter_count}, "
            f"missing_base_ts_count={missing_base_ts_count}"
        )


class CustomBusinessLogic(SqlBackedAnalysisBusinessLogic):
    def __init__(self) -> None:
        super().__init__(analysis_code="custom_biz", sql_directory_name="custom_business_example")
        self.summarize_rules_sql = self.sql_path("summarize_business_rules.sql")
        self.apply_priority_rules_sql = self.sql_path("apply_priority_rules.sql")
        self.apply_special_rules_sql = self.sql_path("apply_special_rules.sql")
        self.validate_rules_sql = self.sql_path("validate_parameter_quality.sql")

    def summarize_rule_scope(
        self,
        config: AnalysisConfig,
        context: Mapping[str, Any],
        batch: BatchContext,
    ) -> CustomBusinessBatchContext:
        summary = self.fetch_one(config, context, batch, self.summarize_rules_sql)
        return enrich_batch_with_rule_summary(batch, summary)

    def apply_priority_rules(
        self,
        config: AnalysisConfig,
        context: Mapping[str, Any],
        batch: CustomBusinessBatchContext,
    ) -> CustomBusinessBatchContext:
        if coerce_int(batch.get("priority_a_count", 0)) == 0:
            return {**batch, "priority_rule_applied_rows": 0}

        applied_rows = self.execute(config, context, batch, self.apply_priority_rules_sql)
        return {**batch, "priority_rule_applied_rows": applied_rows}

    def apply_special_rules(
        self,
        config: AnalysisConfig,
        context: Mapping[str, Any],
        batch: CustomBusinessBatchContext,
    ) -> CustomBusinessBatchContext:
        if coerce_int(batch.get("special_rule_count", 0)) == 0:
            return {**batch, "special_rule_applied_rows": 0}

        applied_rows = self.execute(config, context, batch, self.apply_special_rules_sql)
        return {**batch, "special_rule_applied_rows": applied_rows}

    def validate_parameter_quality(
        self,
        config: AnalysisConfig,
        context: Mapping[str, Any],
        batch: CustomBusinessBatchContext,
    ) -> CustomBusinessBatchContext:
        summary = self.fetch_one(config, context, batch, self.validate_rules_sql)
        assert_quality_gate_passed(summary)
        return {**batch, "quality_gate_passed": True}


BUSINESS_LOGIC = CustomBusinessLogic()
