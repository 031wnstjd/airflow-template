from pathlib import Path

from airflow_template.core.config import load_analysis_configs
from airflow_template.core.sql import render_sql

ROOT = Path(__file__).resolve().parents[1]


def test_all_analysis_configs_are_loadable() -> None:
    configs = load_analysis_configs(ROOT / "include" / "analysis_definitions")
    assert len(configs) >= 2
    for config in configs:
        assert config.dag_id.startswith("analysis_")
        assert config.oracle_conn_id == "oracle_analytics"
        assert all(path.exists() for path in config.sql.paths())


def test_sql_templates_render_without_placeholders_left_over() -> None:
    config = load_analysis_configs(ROOT / "include" / "analysis_definitions")[0]
    rendered = render_sql(
        config.sql.prepare_batch,
        {
            **config.sql_context,
            "analysis_code": config.analysis_code,
            "batch_id": "BATCH_TEST",
            "run_id": "manual__2026-03-24",
            "logical_date": "2026-03-24T00:00:00+09:00",
            "data_interval_start": "2026-03-24T00:00:00+09:00",
            "data_interval_end": "2026-03-25T00:00:00+09:00",
            "workorder_limit": 100,
        },
    )
    assert "{{" not in rendered
    assert config.sql_context["source_schema"] in rendered
    assert config.sql_context["target_schema"] in rendered
