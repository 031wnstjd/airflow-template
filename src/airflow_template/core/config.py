from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from airflow_template.core.contracts import AnalysisConfig, ChartApiConfig, SqlFileSet


def load_analysis_configs(config_dir: Path) -> list[AnalysisConfig]:
    return [load_analysis_config(path) for path in sorted(config_dir.glob("*.json"))]


def load_analysis_config(config_path: Path) -> AnalysisConfig:
    raw = json.loads(config_path.read_text(encoding="utf-8"))
    project_root = config_path.parents[2]

    sql = SqlFileSet(
        prepare_batch=_resolve_path(project_root, raw["sql"]["prepare_batch"]),
        summarize_batch=_resolve_path(project_root, raw["sql"]["summarize_batch"]),
        merge_target=_resolve_path(project_root, raw["sql"]["merge_target"]),
        generate_chart_params=_resolve_path(project_root, raw["sql"]["generate_chart_params"]),
        select_chart_params=_resolve_path(project_root, raw["sql"]["select_chart_params"]),
        finalize_batch=_resolve_path(project_root, raw["sql"]["finalize_batch"]),
    )

    chart_api = ChartApiConfig(
        http_conn_id=raw["chart_api"]["http_conn_id"],
        endpoint=raw["chart_api"]["endpoint"],
        method=raw["chart_api"].get("method", "POST"),
        timeout_seconds=int(raw["chart_api"].get("timeout_seconds", 30)),
        batch_size=int(raw["chart_api"].get("batch_size", 100)),
        headers=dict(raw["chart_api"].get("headers", {})),
    )

    config = AnalysisConfig(
        analysis_code=raw["analysis_code"],
        dag_id=raw["dag_id"],
        display_name=raw.get("display_name", raw["dag_id"]),
        description=raw.get("description", raw["dag_id"]),
        schedule=raw.get("schedule"),
        start_date=raw["start_date"],
        catchup=bool(raw.get("catchup", False)),
        tags=tuple(raw.get("tags", [])),
        owner=raw.get("owner", "data-platform"),
        retries=int(raw.get("retries", 2)),
        retry_delay_minutes=int(raw.get("retry_delay_minutes", 5)),
        max_active_runs=int(raw.get("max_active_runs", 1)),
        oracle_conn_id=raw["oracle_conn_id"],
        oracle_pool=raw.get("oracle_pool"),
        http_pool=raw.get("http_pool"),
        workorder_limit=int(raw.get("workorder_limit", 10000)),
        chart_fetch_size=int(raw.get("chart_fetch_size", 500)),
        chart_api=chart_api,
        sql=sql,
        sql_context=dict(raw.get("sql_context", {})),
        config_path=config_path,
    )
    validate_analysis_config(config)
    return config


def validate_analysis_config(config: AnalysisConfig) -> None:
    missing = [path for path in config.sql.paths() if not path.exists()]
    if missing:
        raise FileNotFoundError(f"Missing SQL files for {config.analysis_code}: {missing}")
    if config.chart_api.batch_size <= 0:
        raise ValueError(f"chart_api.batch_size must be > 0: {config.analysis_code}")
    if config.chart_fetch_size <= 0:
        raise ValueError(f"chart_fetch_size must be > 0: {config.analysis_code}")
    if config.workorder_limit <= 0:
        raise ValueError(f"workorder_limit must be > 0: {config.analysis_code}")


def build_sql_template_context(config: AnalysisConfig, bind_variables: dict[str, Any]) -> dict[str, Any]:
    return {
        **config.sql_context,
        "analysis_code": config.analysis_code,
        "dag_id": config.dag_id,
        **bind_variables,
    }


def _resolve_path(project_root: Path, raw_path: str) -> Path:
    candidate = Path(raw_path)
    if candidate.is_absolute():
        return candidate
    return (project_root / candidate).resolve()
