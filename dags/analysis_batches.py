"""Config-driven DAG registration entrypoint.

이 파일은 DagFactory 패턴으로 표현 가능한 분석 DAG를 한 번에 등록한다.
비즈니스 로직이 매우 복잡한 분석은 `dags/custom_business_logic_example.py` 같은 hand-written DAG로 분리한다.
"""

from __future__ import annotations

from pathlib import Path

from airflow_template.core.config import load_analysis_configs
from airflow_template.orchestration.dag_factory import build_analysis_dag

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = PROJECT_ROOT / "include" / "analysis_definitions"

for analysis_config in load_analysis_configs(CONFIG_DIR):
    globals()[analysis_config.dag_id] = build_analysis_dag(analysis_config.config_path.as_posix())
