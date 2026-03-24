from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from airflow_template.integrations.repositories.base import BaseRepository, ConnectionLike


class PostgresRepository(BaseRepository):
    """Airflow PostgresHook 기반 범용 Repository.

    OracleRepository와 같은 공통 사용 패턴을 유지하면서,
    Postgres 전용 helper만 별도로 제공한다.
    """

    def _get_connection(self) -> ConnectionLike:
        """Airflow Postgres connection id로 실제 DB connection을 연다."""
        return self._get_hook().get_conn()

    def insert_rows(
        self,
        table: str,
        rows: Sequence[tuple[Any, ...]],
        *,
        target_fields: Sequence[str] | None = None,
        commit_every: int = 1000,
        replace: bool = False,
        executemany: bool = False,
        fast_executemany: bool = False,
        autocommit: bool = False,
    ) -> None:
        """PostgresHook의 insert_rows helper를 그대로 감싼다.

        대량 적재 시 executemany/fast_executemany 옵션을 켜서 사용할 수 있다.
        """
        self._get_hook().insert_rows(
            table=table,
            rows=list(rows),
            target_fields=list(target_fields) if target_fields is not None else None,
            commit_every=commit_every,
            replace=replace,
            executemany=executemany,
            fast_executemany=fast_executemany,
            autocommit=autocommit,
        )

    def copy_expert(self, sql: str, filename: str) -> None:
        """COPY ... FROM/TO STDIN 같은 PostgreSQL 고속 입출력을 수행한다."""
        self._get_hook().copy_expert(sql=sql, filename=filename)

    def get_table_primary_key(self, table: str, *, schema: str | None = "public") -> list[str] | None:
        """대상 테이블의 primary key 컬럼 목록을 조회한다."""
        return self._get_hook().get_table_primary_key(table=table, schema=schema)

    def _get_hook(self):
        """Postgres 전용 provider hook을 생성한다."""
        from airflow.providers.postgres.hooks.postgres import PostgresHook

        return PostgresHook(postgres_conn_id=self.connection_id)
