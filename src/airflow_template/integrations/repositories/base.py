from __future__ import annotations

from collections.abc import Iterable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import Any, Protocol, TypeAlias

# 단건 SQL의 바인드 파라미터 타입.
# - named bind: {"batch_id": "..."}
# - positional bind: (1, "READY")
# - 파라미터 없음: None
QueryParameters: TypeAlias = Mapping[str, Any] | Sequence[Any] | None

# 여러 statement를 순차 실행할 때 statement별 파라미터 목록.
StatementParameters: TypeAlias = Iterable[QueryParameters] | None


class CursorLike(Protocol):
    """DB-API cursor에서 이 레이어가 기대하는 최소 인터페이스."""

    rowcount: int | None
    description: Sequence[Sequence[Any]] | None
    arraysize: int

    def execute(self, operation: str, parameters: QueryParameters = None) -> Any: ...

    def executemany(self, operation: str, seq_of_parameters: Iterable[QueryParameters]) -> Any: ...

    def fetchone(self) -> Sequence[Any] | None: ...

    def fetchall(self) -> list[Sequence[Any]]: ...

    def fetchmany(self, size: int | None = None) -> list[Sequence[Any]]: ...

    def close(self) -> None: ...


class ConnectionLike(Protocol):
    """DB-API connection에서 이 레이어가 기대하는 최소 인터페이스."""

    def cursor(self) -> CursorLike: ...

    def commit(self) -> None: ...

    def rollback(self) -> None: ...

    def close(self) -> None: ...


class DatabaseSession:
    """하나의 DB connection 생명주기를 감싸는 세션 객체.

    주 용도:
    - 여러 SQL을 하나의 task 안에서 같은 트랜잭션으로 묶기
    - cursor open/close 반복을 호출부에서 숨기기
    - 성공 시 commit, 예외 시 rollback 정책을 일관되게 적용하기
    """

    def __init__(self, connection: ConnectionLike, *, commit_on_exit: bool = True):
        self.connection = connection
        self.commit_on_exit = commit_on_exit
        self._closed = False

    def __enter__(self) -> DatabaseSession:
        """with 블록에서 세션 자신을 반환한다."""
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """성공 시 commit, 실패 시 rollback 후 connection을 닫는다."""
        if exc_type is None:
            self.close(commit=self.commit_on_exit)
        else:
            self.close(commit=False)

    def execute(self, sql: str, parameters: QueryParameters = None) -> int:
        """단일 SQL을 실행하고 영향 row 수를 반환한다."""
        with self.cursor() as cursor:
            self._execute(cursor, sql, parameters)
            return int(cursor.rowcount or 0)

    def execute_many(self, sql: str, parameter_sets: Iterable[QueryParameters]) -> int:
        """같은 SQL을 여러 파라미터 세트에 대해 executemany로 실행한다."""
        with self.cursor() as cursor:
            cursor.executemany(sql, list(parameter_sets))
            return int(cursor.rowcount or 0)

    def execute_statements(
        self,
        statements: Iterable[str],
        *,
        parameter_sets: StatementParameters = None,
    ) -> list[int]:
        """여러 SQL을 같은 세션/트랜잭션 안에서 순차 실행한다.

        주의:
        - statement 개수와 parameter_sets 개수는 같아야 한다.
        - parameter_sets를 주지 않으면 모든 statement를 파라미터 없이 실행한다.
        """
        statements_list = list(statements)
        parameter_list: list[QueryParameters]
        if parameter_sets is None:
            parameter_list = [None] * len(statements_list)
        else:
            parameter_list = list(parameter_sets)

        if len(statements_list) != len(parameter_list):
            raise ValueError("statements and parameter_sets length must match")

        results: list[int] = []
        for sql, parameters in zip(statements_list, parameter_list, strict=True):
            results.append(self.execute(sql, parameters))
        return results

    def fetch_one(self, sql: str, parameters: QueryParameters = None) -> dict[str, Any]:
        """첫 번째 row를 dict로 반환한다. 결과가 없으면 빈 dict를 반환한다."""
        with self.cursor() as cursor:
            self._execute(cursor, sql, parameters)
            row = cursor.fetchone()
            if row is None:
                return {}
            return self._row_to_record(cursor, row)

    def fetch_all(self, sql: str, parameters: QueryParameters = None) -> list[dict[str, Any]]:
        """전체 결과를 dict 리스트로 반환한다."""
        with self.cursor() as cursor:
            self._execute(cursor, sql, parameters)
            return [self._row_to_record(cursor, row) for row in cursor.fetchall()]

    def fetch_value(self, sql: str, parameters: QueryParameters = None) -> Any:
        """첫 row의 첫 column 값 하나만 필요할 때 사용한다."""
        with self.cursor() as cursor:
            self._execute(cursor, sql, parameters)
            row = cursor.fetchone()
            return None if row is None else row[0]

    def iter_rows(
        self,
        sql: str,
        parameters: QueryParameters = None,
        *,
        arraysize: int = 500,
    ) -> Iterator[Sequence[Any]]:
        """대용량 결과를 row tuple 단위로 스트리밍한다."""
        with self.cursor(arraysize=arraysize) as cursor:
            self._execute(cursor, sql, parameters)
            while rows := cursor.fetchmany(arraysize):
                for row in rows:
                    yield row

    def iter_records(
        self,
        sql: str,
        parameters: QueryParameters = None,
        *,
        arraysize: int = 500,
    ) -> Iterator[dict[str, Any]]:
        """대용량 결과를 dict row 단위로 스트리밍한다."""
        with self.cursor(arraysize=arraysize) as cursor:
            self._execute(cursor, sql, parameters)
            while rows := cursor.fetchmany(arraysize):
                for row in rows:
                    yield self._row_to_record(cursor, row)

    def exists(self, sql: str, parameters: QueryParameters = None) -> bool:
        """결과 row 존재 여부만 빠르게 확인할 때 사용한다."""
        return self.fetch_value(sql, parameters) is not None

    def close(self, *, commit: bool) -> None:
        """세션을 종료한다. 이미 닫혔으면 아무 작업도 하지 않는다."""
        if self._closed:
            return
        try:
            if commit:
                self.connection.commit()
            else:
                self.connection.rollback()
        finally:
            self.connection.close()
            self._closed = True

    @contextmanager
    def cursor(self, *, arraysize: int | None = None) -> Iterator[CursorLike]:
        """cursor 생성/해제를 공통 처리한다.

        arraysize를 주면 fetchmany 기반 스트리밍 성능 튜닝에 활용할 수 있다.
        """
        cursor = self.connection.cursor()
        if arraysize is not None:
            cursor.arraysize = arraysize
        try:
            yield cursor
        finally:
            cursor.close()

    @staticmethod
    def _execute(cursor: CursorLike, sql: str, parameters: QueryParameters = None) -> None:
        """파라미터 유무에 따라 cursor.execute 호출 방식을 분기한다."""
        if parameters is None:
            cursor.execute(sql)
            return
        cursor.execute(sql, parameters)

    @staticmethod
    def _row_to_record(cursor: CursorLike, row: Sequence[Any]) -> dict[str, Any]:
        """cursor.description을 이용해 tuple row를 dict row로 변환한다."""
        columns = [str(description[0]).lower() for description in (cursor.description or [])]
        return dict(zip(columns, row, strict=False))


class BaseRepository:
    """DB별 hook 차이를 숨기고 공통 조회/실행 API를 제공하는 베이스 클래스.

    하위 클래스는 `_get_connection()`만 구현하면 공통 기능을 바로 사용할 수 있다.
    """

    def __init__(self, connection_id: str):
        self.connection_id = connection_id

    def session(self, *, commit_on_exit: bool = True) -> DatabaseSession:
        """새 DB connection으로 세션 객체를 연다."""
        return DatabaseSession(self._get_connection(), commit_on_exit=commit_on_exit)

    def transaction(self) -> DatabaseSession:
        """성공 시 commit되는 트랜잭션 세션을 연다."""
        return self.session(commit_on_exit=True)

    def execute(self, sql: str, parameters: QueryParameters = None) -> int:
        """단일 SQL 실행용 편의 메서드."""
        with self.session() as session:
            return session.execute(sql, parameters)

    def execute_many(self, sql: str, parameter_sets: Iterable[QueryParameters]) -> int:
        """executemany 실행용 편의 메서드."""
        with self.session() as session:
            return session.execute_many(sql, parameter_sets)

    def execute_statements(
        self,
        statements: Iterable[str],
        *,
        parameter_sets: StatementParameters = None,
    ) -> list[int]:
        """여러 SQL을 각각 새 cursor로 순차 실행한다."""
        with self.session() as session:
            return session.execute_statements(statements, parameter_sets=parameter_sets)

    def fetch_one(self, sql: str, parameters: QueryParameters = None) -> dict[str, Any]:
        """단일 row 조회용 편의 메서드."""
        with self.session(commit_on_exit=False) as session:
            return session.fetch_one(sql, parameters)

    def fetch_all(self, sql: str, parameters: QueryParameters = None) -> list[dict[str, Any]]:
        """전체 row 조회용 편의 메서드."""
        with self.session(commit_on_exit=False) as session:
            return session.fetch_all(sql, parameters)

    def fetch_value(self, sql: str, parameters: QueryParameters = None) -> Any:
        """스칼라 값 하나 조회용 편의 메서드."""
        with self.session(commit_on_exit=False) as session:
            return session.fetch_value(sql, parameters)

    def exists(self, sql: str, parameters: QueryParameters = None) -> bool:
        """결과 존재 여부만 확인하는 편의 메서드."""
        with self.session(commit_on_exit=False) as session:
            return session.exists(sql, parameters)

    def iter_rows(
        self,
        sql: str,
        parameters: QueryParameters = None,
        *,
        arraysize: int = 500,
    ) -> Iterator[Sequence[Any]]:
        """대량 조회 결과를 tuple row로 스트리밍한다."""
        with self.session(commit_on_exit=False) as session:
            yield from session.iter_rows(sql, parameters, arraysize=arraysize)

    def iter_records(
        self,
        sql: str,
        parameters: QueryParameters = None,
        *,
        arraysize: int = 500,
    ) -> Iterator[dict[str, Any]]:
        """대량 조회 결과를 dict row로 스트리밍한다."""
        with self.session(commit_on_exit=False) as session:
            yield from session.iter_records(sql, parameters, arraysize=arraysize)

    def _get_connection(self) -> ConnectionLike:
        """DB별 하위 클래스가 실제 connection 획득 방식을 구현한다."""
        raise NotImplementedError
