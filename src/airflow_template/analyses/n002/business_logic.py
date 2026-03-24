"""N002 분석 전용 파라미터 비즈니스 로직 예시.

예시 시나리오:
- VIP 고객/설비는 더 넓은 window 사용
- 야간 접수 건은 별도 집계 규칙 사용
- merge 전에 파라미터 품질 검사 수행
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any

from airflow_template.analyses.base import SqlBackedAnalysisBusinessLogic, coerce_int
from airflow_template.core.contracts import AnalysisConfig, BatchContext


class N002BusinessBatchContext(BatchContext, total=False):
    vip_target_count: int
    night_shift_count: int
    parameter_strategy: str
    n002_rule_applied_rows: int
    quality_gate_passed: bool


class N002ParameterBusinessLogic(SqlBackedAnalysisBusinessLogic):
    def __init__(self) -> None:
        super().__init__(analysis_code="n002")
        self.summarize_rules_sql = self.sql_path("business", "summarize_rules.sql")
        self.apply_rules_sql = self.sql_path("business", "apply_rules.sql")
        self.validate_rules_sql = self.sql_path("business", "validate_rules.sql")

    def summarize_rules(
        self,
        config: AnalysisConfig,
        context: Mapping[str, Any],
        batch: BatchContext,
    ) -> N002BusinessBatchContext:
        summary = self.fetch_one(config, context, batch, self.summarize_rules_sql)
        vip_target_count = coerce_int(summary.get("vip_target_count"))
        night_shift_count = coerce_int(summary.get("night_shift_count"))

        if vip_target_count and night_shift_count:
            strategy = "vip-and-night-shift"
        elif vip_target_count:
            strategy = "vip-window-extension"
        elif night_shift_count:
            strategy = "night-shift-override"
        else:
            strategy = "default"

        return {
            **batch,
            "vip_target_count": vip_target_count,
            "night_shift_count": night_shift_count,
            "parameter_strategy": strategy,
            "n002_rule_applied_rows": coerce_int(batch.get("n002_rule_applied_rows", 0)),
            "quality_gate_passed": bool(batch.get("quality_gate_passed", False)),
        }

    def apply_parameter_rules(
        self,
        config: AnalysisConfig,
        context: Mapping[str, Any],
        batch: N002BusinessBatchContext,
    ) -> N002BusinessBatchContext:
        if coerce_int(batch.get("vip_target_count", 0)) == 0 and coerce_int(batch.get("night_shift_count", 0)) == 0:
            return {**batch, "n002_rule_applied_rows": 0}

        applied_rows = self.execute(config, context, batch, self.apply_rules_sql)
        return {**batch, "n002_rule_applied_rows": applied_rows}

    def validate_parameter_quality(
        self,
        config: AnalysisConfig,
        context: Mapping[str, Any],
        batch: N002BusinessBatchContext,
    ) -> N002BusinessBatchContext:
        summary = self.fetch_one(config, context, batch, self.validate_rules_sql)
        invalid_parameter_count = coerce_int(summary.get("invalid_parameter_count"))
        missing_method_count = coerce_int(summary.get("missing_method_count"))

        if invalid_parameter_count or missing_method_count:
            raise ValueError(
                "n002 parameter quality gate failed: "
                f"invalid_parameter_count={invalid_parameter_count}, "
                f"missing_method_count={missing_method_count}"
            )
        return {**batch, "quality_gate_passed": True}


BUSINESS_LOGIC = N002ParameterBusinessLogic()
