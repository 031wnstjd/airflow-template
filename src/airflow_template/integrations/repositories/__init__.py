"""Repository implementations backed by Airflow provider hooks."""

from airflow_template.integrations.repositories.base import BaseRepository, ConnectionLike, CursorLike, DatabaseSession
from airflow_template.integrations.repositories.oracle import OracleRepository
from airflow_template.integrations.repositories.postgres import PostgresRepository

__all__ = [
    'BaseRepository',
    'ConnectionLike',
    'CursorLike',
    'DatabaseSession',
    'OracleRepository',
    'PostgresRepository',
]
