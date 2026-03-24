from __future__ import annotations

from collections.abc import Iterable, Sequence
from typing import Any

from airflow_template.integrations.repositories.base import BaseRepository, ConnectionLike


class OracleRepository(BaseRepository):
    """Airflow OracleHook 기반 범용 Repository.

    공통 CRUD/조회 기능은 BaseRepository에서 받고,
    Oracle 전용 helper만 추가로 노출한다.
    """

    def _get_connection(self) -> ConnectionLike:
        """Airflow Oracle connection id로 실제 DB connection을 연다."""
        return self._get_hook().get_conn()

    def call_procedure(
        self,
        identifier: str,
        *,
        autocommit: bool = False,
        parameters: Any = None,
    ) -> Any:
        """Oracle stored procedure/package procedure를 호출한다."""
        return self._get_hook().callproc(identifier, autocommit=autocommit, parameters=parameters)

    def insert_rows(
        self,
        table: str,
        rows: Sequence[tuple[Any, ...]],
        *,
        target_fields: Sequence[str] | None = None,
        commit_every: int = 1000,
        replace: bool = False,
    ) -> None:
        """적은~중간 규모 row insert를 Airflow OracleHook helper로 수행한다."""
        self._get_hook().insert_rows(
            table=table,
            rows=list(rows),
            target_fields=list(target_fields) if target_fields is not None else None,
            commit_every=commit_every,
            replace=replace,
        )

    def bulk_insert_rows(
        self,
        table: str,
        rows: Iterable[tuple[Any, ...]],
        *,
        target_fields: Sequence[str] | None = None,
        commit_every: int = 5000,
        sequence_column: str | None = None,
        sequence_name: str | None = None,
    ) -> None:
        """대량 insert를 executemany 기반 Oracle bulk insert로 수행한다."""
        self._get_hook().bulk_insert_rows(
            table=table,
            rows=rows,
            target_fields=list(target_fields) if target_fields is not None else None,
            commit_every=commit_every,
            sequence_column=sequence_column,
            sequence_name=sequence_name,
        )

    def _get_hook(self):
        """Oracle 전용 provider hook을 생성한다."""
        from airflow.providers.oracle.hooks.oracle import OracleHook

        return OracleHook(oracle_conn_id=self.connection_id)
