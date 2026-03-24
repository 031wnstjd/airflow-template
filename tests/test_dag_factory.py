from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")

from airflow_template.core.config import load_analysis_configs
from airflow_template.orchestration.dag_factory import build_analysis_dag

ROOT = Path(__file__).resolve().parents[1]


def test_build_analysis_dag_has_expected_tasks() -> None:
    config = load_analysis_configs(ROOT / "include" / "analysis_definitions")[0]
    dag = build_analysis_dag(config.config_path.as_posix())

    assert dag.dag_id == config.dag_id
    assert set(dag.task_ids) == {
        "prepare_workorders_and_params",
        "merge_target_table",
        "generate_chart_params",
        "publish_charts",
        "finalize_batch_status",
    }
