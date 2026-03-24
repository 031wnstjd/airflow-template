from __future__ import annotations

import pytest

from airflow_template.core.contracts import BatchContext
from airflow_template.analyses.custom_biz.business_logic import assert_quality_gate_passed, enrich_batch_with_rule_summary



def test_enrich_batch_with_rule_summary_selects_mixed_strategy() -> None:
    batch: BatchContext = {
        "analysis_code": "custom_biz",
        "batch_id": "BATCH_001",
        "run_id": "manual__2026-03-24",
    }
    summary = {
        "priority_a_count": 3,
        "special_rule_count": 2,
    }

    result = enrich_batch_with_rule_summary(batch, summary)

    assert result["parameter_strategy"] == "priority-and-special"
    assert result["priority_a_count"] == 3
    assert result["special_rule_count"] == 2



def test_enrich_batch_with_rule_summary_defaults_when_no_extra_rule_exists() -> None:
    batch: BatchContext = {
        "analysis_code": "custom_biz",
        "batch_id": "BATCH_001",
        "run_id": "manual__2026-03-24",
    }

    result = enrich_batch_with_rule_summary(batch, {})

    assert result["parameter_strategy"] == "default"
    assert result["priority_a_count"] == 0
    assert result["special_rule_count"] == 0



def test_assert_quality_gate_passed_accepts_clean_summary() -> None:
    assert_quality_gate_passed({
        "invalid_parameter_count": 0,
        "missing_base_ts_count": 0,
    })



def test_assert_quality_gate_passed_raises_for_invalid_summary() -> None:
    with pytest.raises(ValueError, match="quality gate failed"):
        assert_quality_gate_passed({
            "invalid_parameter_count": 1,
            "missing_base_ts_count": 0,
        })
