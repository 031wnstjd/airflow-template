"""Airflow 3 Task API template package.

실전 권장 패키지 구조:
- `airflow_template.core`: config/contracts/runtime/sql
- `airflow_template.integrations`: DB/API integration
- `airflow_template.orchestration`: DAG/pipeline
- `airflow_template.analyses`: 분석 코드별 business logic
"""

from airflow_template.integrations.repositories.oracle import OracleRepository
from airflow_template.integrations.repositories.postgres import PostgresRepository
from airflow_template.integrations.repositories.base import BaseRepository, DatabaseSession

__all__ = [
    "BaseRepository",
    "DatabaseSession",
    "OracleRepository",
    "PostgresRepository",
]
