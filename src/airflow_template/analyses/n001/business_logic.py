"""N001 분석 전용 파라미터 비즈니스 로직 예시.

예시 시나리오:
- priority A 대상은 더 짧은 aggregation window를 사용
- 특정 위험 점수 테이블에 걸린 대상은 aggregation method를 MAX로 override
- merge 전에 파라미터 품질 검사를 수행
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from airflow_template.analyses.base import SqlBackedAnalysisBusinessLogic, coerce_int
from airflow_template.core.contracts import AnalysisConfig, BatchContext


class N001BusinessBatchContext(BatchContext, total=False):
    priority_a_count: int
    risk_override_count: int
    parameter_strategy: str
    n001_rule_applied_rows: int
    quality_gate_passed: bool


class N001ParameterBusinessLogic(SqlBackedAnalysisBusinessLogic):
    def __init__(self) -> None:
        super().__init__(analysis_code="n001")
        self.summarize_rules_sql = self.sql_path("business", "summarize_rules.sql")
        self.apply_rules_sql = self.sql_path("business", "apply_rules.sql")
        self.validate_rules_sql = self.sql_path("business", "validate_rules.sql")

    def summarize_rules(
        self,
        config: AnalysisConfig,
        context: Mapping[str, Any],
        batch: BatchContext,
    ) -> N001BusinessBatchContext:
        summary = self.fetch_one(config, context, batch, self.summarize_rules_sql)
        priority_a_count = coerce_int(summary.get("priority_a_count"))
        risk_override_count = coerce_int(summary.get("risk_override_count"))

        if priority_a_count and risk_override_count:
            strategy = "priority-and-risk-override"
        elif priority_a_count:
            strategy = "priority-short-window"
        elif risk_override_count:
            strategy = "risk-override"
        else:
            strategy = "default"

        return {
            **batch,
            "priority_a_count": priority_a_count,
            "risk_override_count": risk_override_count,
            "parameter_strategy": strategy,
            "n001_rule_applied_rows": coerce_int(batch.get("n001_rule_applied_rows", 0)),
            "quality_gate_passed": bool(batch.get("quality_gate_passed", False)),
        }

    def apply_parameter_rules(
        self,
        config: AnalysisConfig,
        context: Mapping[str, Any],
        batch: N001BusinessBatchContext,
    ) -> N001BusinessBatchContext:
        if coerce_int(batch.get("priority_a_count", 0)) == 0 and coerce_int(batch.get("risk_override_count", 0)) == 0:
            return {**batch, "n001_rule_applied_rows": 0}

        applied_rows = self.execute(config, context, batch, self.apply_rules_sql)
        return {**batch, "n001_rule_applied_rows": applied_rows}

    def validate_parameter_quality(
        self,
        config: AnalysisConfig,
        context: Mapping[str, Any],
        batch: N001BusinessBatchContext,
    ) -> N001BusinessBatchContext:
        summary = self.fetch_one(config, context, batch, self.validate_rules_sql)
        invalid_parameter_count = coerce_int(summary.get("invalid_parameter_count"))
        missing_window_count = coerce_int(summary.get("missing_window_count"))

        if invalid_parameter_count or missing_window_count:
            raise ValueError(
                "n001 parameter quality gate failed: "
                f"invalid_parameter_count={invalid_parameter_count}, "
                f"missing_window_count={missing_window_count}"
            )
        return {**batch, "quality_gate_passed": True}


BUSINESS_LOGIC = N001ParameterBusinessLogic()
