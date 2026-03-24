from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, TypedDict


@dataclass(frozen=True, slots=True)
class SqlFileSet:
    prepare_batch: Path
    summarize_batch: Path
    merge_target: Path
    generate_chart_params: Path
    select_chart_params: Path
    finalize_batch: Path

    def paths(self) -> tuple[Path, ...]:
        return (
            self.prepare_batch,
            self.summarize_batch,
            self.merge_target,
            self.generate_chart_params,
            self.select_chart_params,
            self.finalize_batch,
        )


@dataclass(frozen=True, slots=True)
class ChartApiConfig:
    http_conn_id: str
    endpoint: str
    method: str = "POST"
    timeout_seconds: int = 30
    batch_size: int = 100
    headers: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class AnalysisConfig:
    analysis_code: str
    dag_id: str
    display_name: str
    description: str
    schedule: str | None
    start_date: str
    catchup: bool
    tags: tuple[str, ...]
    owner: str
    retries: int
    retry_delay_minutes: int
    max_active_runs: int
    oracle_conn_id: str
    oracle_pool: str | None
    http_pool: str | None
    workorder_limit: int
    chart_fetch_size: int
    chart_api: ChartApiConfig
    sql: SqlFileSet
    sql_context: dict[str, Any]
    config_path: Path


class BatchContext(TypedDict, total=False):
    analysis_code: str
    batch_id: str
    run_id: str
    logical_date: str | None
    data_interval_start: str | None
    data_interval_end: str | None
    workorder_count: int
    parameter_count: int
    target_affected_rows: int
    chart_parameter_count: int
    chart_request_count: int
    api_batch_count: int
    finalized: bool
