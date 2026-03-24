from __future__ import annotations

import hashlib
from collections.abc import Mapping
from datetime import date, datetime
from decimal import Decimal
from typing import Any

from airflow_template.core.contracts import AnalysisConfig, BatchContext


def build_batch_id(analysis_code: str, run_id: str) -> str:
    digest = hashlib.sha1(f"{analysis_code}:{run_id}".encode("utf-8")).hexdigest()[:16]
    normalized_code = analysis_code.upper().replace("-", "_")
    return f"{normalized_code}_{digest}"


def extract_runtime_values(context: Mapping[str, Any]) -> dict[str, Any]:
    dag_run = context.get("dag_run")
    run_id = str(context.get("run_id") or getattr(dag_run, "run_id", "manual__missing"))
    logical_date = context.get("logical_date") or getattr(dag_run, "logical_date", None)
    data_interval_start = context.get("data_interval_start") or getattr(dag_run, "data_interval_start", None)
    data_interval_end = context.get("data_interval_end") or getattr(dag_run, "data_interval_end", None)

    return {
        "run_id": run_id,
        "logical_date": _serialize_scalar(logical_date),
        "data_interval_start": _serialize_scalar(data_interval_start),
        "data_interval_end": _serialize_scalar(data_interval_end),
    }


def build_bind_variables(
    config: AnalysisConfig,
    context: Mapping[str, Any],
    batch: BatchContext | None = None,
) -> dict[str, Any]:
    runtime_values = extract_runtime_values(context)
    batch_id = batch["batch_id"] if batch else build_batch_id(config.analysis_code, runtime_values["run_id"])

    return {
        "analysis_code": config.analysis_code,
        "batch_id": batch_id,
        "run_id": runtime_values["run_id"],
        "logical_date": runtime_values["logical_date"],
        "data_interval_start": runtime_values["data_interval_start"],
        "data_interval_end": runtime_values["data_interval_end"],
        "workorder_limit": config.workorder_limit,
        "target_affected_rows": int((batch or {}).get("target_affected_rows", 0)),
        "chart_request_count": int((batch or {}).get("chart_request_count", 0)),
        "api_batch_count": int((batch or {}).get("api_batch_count", 0)),
    }


def to_jsonable_record(record: Mapping[str, Any]) -> dict[str, Any]:
    return {key: _serialize_scalar(value) for key, value in record.items()}


def _serialize_scalar(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    return value
