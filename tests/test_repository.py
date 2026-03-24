from __future__ import annotations

from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any

import pytest

from airflow_template.integrations.repositories.oracle import OracleRepository
from airflow_template.integrations.repositories.postgres import PostgresRepository
from airflow_template.integrations.repositories.base import BaseRepository, ConnectionLike, CursorLike, QueryParameters


@dataclass
class CursorPlan:
    description: list[tuple[str, ...]] | None = None
    fetchone_result: Sequence[Any] | None = None
    fetchall_result: list[Sequence[Any]] = field(default_factory=list)
    fetchmany_batches: list[list[Sequence[Any]]] = field(default_factory=list)
    rowcount: int = 0
    raise_on_execute: Exception | None = None


class FakeCursor:
    def __init__(self, plan: CursorPlan, operations: list[tuple[Any, ...]]):
        self.plan = plan
        self.operations = operations
        self.description: Sequence[Sequence[Any]] | None = plan.description
        self.rowcount: int | None = plan.rowcount
        self.arraysize = 1
        self._fetchmany_batches = list(plan.fetchmany_batches)

    def execute(self, operation: str, parameters: QueryParameters = None) -> None:
        self.operations.append(("execute", operation, parameters))
        if self.plan.raise_on_execute is not None:
            raise self.plan.raise_on_execute

    def executemany(self, operation: str, seq_of_parameters: Iterable[QueryParameters]) -> None:
        payload = list(seq_of_parameters)
        self.operations.append(("executemany", operation, payload))
        if self.plan.raise_on_execute is not None:
            raise self.plan.raise_on_execute

    def fetchone(self) -> Sequence[Any] | None:
        return self.plan.fetchone_result

    def fetchall(self) -> list[Sequence[Any]]:
        return list(self.plan.fetchall_result)

    def fetchmany(self, size: int | None = None) -> list[Sequence[Any]]:
        if not self._fetchmany_batches:
            return []
        return self._fetchmany_batches.pop(0)

    def close(self) -> None:
        self.operations.append(("cursor_close",))


class FakeConnection:
    def __init__(self, plans: list[CursorPlan]):
        self.plans = list(plans)
        self.operations: list[tuple[Any, ...]] = []
        self.commit_count = 0
        self.rollback_count = 0
        self.close_count = 0

    def cursor(self) -> CursorLike:
        if not self.plans:
            raise AssertionError("No cursor plan configured")
        return FakeCursor(self.plans.pop(0), self.operations)

    def commit(self) -> None:
        self.commit_count += 1
        self.operations.append(("commit",))

    def rollback(self) -> None:
        self.rollback_count += 1
        self.operations.append(("rollback",))

    def close(self) -> None:
        self.close_count += 1
        self.operations.append(("connection_close",))


class StubRepository(BaseRepository):
    def __init__(self, connections: list[FakeConnection]):
        super().__init__("stub")
        self._connections = list(connections)

    def _get_connection(self) -> ConnectionLike:
        if not self._connections:
            raise AssertionError("No connection configured")
        return self._connections.pop(0)


def test_base_repository_supports_fetching_and_iteration() -> None:
    fetch_one_connection = FakeConnection(
        [CursorPlan(description=[("WORKORDER_ID",), ("STATUS",)], fetchone_result=(101, "READY"))]
    )
    fetch_all_connection = FakeConnection(
        [
            CursorPlan(
                description=[("WORKORDER_ID",), ("STATUS",)],
                fetchall_result=[(101, "READY"), (102, "DONE")],
            )
        ]
    )
    iter_connection = FakeConnection(
        [
            CursorPlan(
                description=[("WORKORDER_ID",), ("STATUS",)],
                fetchmany_batches=[[(101, "READY")], [(102, "DONE")], []],
            )
        ]
    )
    scalar_connection = FakeConnection([CursorPlan(description=[("CNT",)], fetchone_result=(2,))])
    exists_connection = FakeConnection([CursorPlan(description=[("FOUND",)], fetchone_result=(1,))])

    repo = StubRepository(
        [fetch_one_connection, fetch_all_connection, iter_connection, scalar_connection, exists_connection]
    )

    assert repo.fetch_one("select * from sample") == {"workorder_id": 101, "status": "READY"}
    assert repo.fetch_all("select * from sample") == [
        {"workorder_id": 101, "status": "READY"},
        {"workorder_id": 102, "status": "DONE"},
    ]
    assert list(repo.iter_records("select * from sample", arraysize=1)) == [
        {"workorder_id": 101, "status": "READY"},
        {"workorder_id": 102, "status": "DONE"},
    ]
    assert repo.fetch_value("select count(*) from sample") == 2
    assert repo.exists("select 1 from dual") is True

    assert fetch_one_connection.rollback_count == 1
    assert fetch_all_connection.rollback_count == 1
    assert iter_connection.rollback_count == 1


def test_session_supports_multi_statement_transaction_and_rollback() -> None:
    connection = FakeConnection(
        [
            CursorPlan(rowcount=2),
            CursorPlan(description=[("ID",), ("STATUS",)], fetchone_result=(10, "READY")),
            CursorPlan(rowcount=3),
        ]
    )
    repo = StubRepository([connection])

    with repo.transaction() as session:
        assert session.execute("update sample set processed = 1") == 2
        assert session.fetch_one("select id, status from sample") == {"id": 10, "status": "READY"}
        assert session.execute_statements(
            ["delete from sample where processed = 0"],
            parameter_sets=[None],
        ) == [3]

    assert connection.commit_count == 1
    assert connection.rollback_count == 0

    failing_connection = FakeConnection([CursorPlan(raise_on_execute=RuntimeError("boom"))])
    failing_repo = StubRepository([failing_connection])

    with pytest.raises(RuntimeError, match="boom"):
        with failing_repo.transaction() as session:
            session.execute("update sample set processed = 1")

    assert failing_connection.commit_count == 0
    assert failing_connection.rollback_count == 1


def test_repository_execute_many_and_statement_length_validation() -> None:
    execute_many_connection = FakeConnection([CursorPlan(rowcount=2)])
    repo = StubRepository([execute_many_connection])

    assert repo.execute_many(
        "insert into sample(id) values (%s)",
        parameter_sets=[(1,), (2,)],
    ) == 2
    assert execute_many_connection.commit_count == 1

    invalid_connection = FakeConnection([])
    invalid_repo = StubRepository([invalid_connection])
    with pytest.raises(ValueError, match="length must match"):
        with invalid_repo.transaction() as session:
            session.execute_statements(["select 1"], parameter_sets=[None, None])


def test_oracle_repository_exposes_provider_specific_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = FakeConnection([CursorPlan(rowcount=1)])
    repo = OracleRepository("oracle_analytics")
    monkeypatch.setattr(repo, "_get_connection", lambda: connection)

    assert repo.execute("update sample set processed = 1") == 1

    class FakeOracleHook:
        def __init__(self) -> None:
            self.calls: list[tuple[Any, ...]] = []

        def callproc(self, identifier: str, autocommit: bool = False, parameters: Any = None) -> dict[str, Any]:
            self.calls.append(("callproc", identifier, autocommit, parameters))
            return {"identifier": identifier, "parameters": parameters}

        def insert_rows(self, **kwargs: Any) -> None:
            self.calls.append(("insert_rows", kwargs))

        def bulk_insert_rows(self, **kwargs: Any) -> None:
            self.calls.append(("bulk_insert_rows", kwargs))

    hook = FakeOracleHook()
    monkeypatch.setattr(repo, "_get_hook", lambda: hook)

    assert repo.call_procedure("pkg.run_analysis", parameters={"batch_id": "B1"}) == {
        "identifier": "pkg.run_analysis",
        "parameters": {"batch_id": "B1"},
    }
    repo.insert_rows("target_table", [(1, "a")], target_fields=["id", "name"])
    repo.bulk_insert_rows("target_table", [(1, "a")], target_fields=["id", "name"])

    assert [call[0] for call in hook.calls] == ["callproc", "insert_rows", "bulk_insert_rows"]


def test_postgres_repository_exposes_provider_specific_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = FakeConnection([CursorPlan(description=[("ID",)], fetchone_result=(1,))])
    repo = PostgresRepository("postgres_analytics")
    monkeypatch.setattr(repo, "_get_connection", lambda: connection)

    assert repo.fetch_value("select 1") == 1

    class FakePostgresHook:
        def __init__(self) -> None:
            self.calls: list[tuple[Any, ...]] = []

        def insert_rows(self, **kwargs: Any) -> None:
            self.calls.append(("insert_rows", kwargs))

        def copy_expert(self, sql: str, filename: str) -> None:
            self.calls.append(("copy_expert", sql, filename))

        def get_table_primary_key(self, table: str, schema: str | None = "public") -> list[str]:
            self.calls.append(("get_table_primary_key", table, schema))
            return ["id"]

    hook = FakePostgresHook()
    monkeypatch.setattr(repo, "_get_hook", lambda: hook)

    repo.insert_rows("target_table", [(1, "a")], target_fields=["id", "name"], executemany=True)
    repo.copy_expert("COPY target_table FROM STDIN", "/tmp/input.csv")
    assert repo.get_table_primary_key("target_table") == ["id"]

    assert [call[0] for call in hook.calls] == ["insert_rows", "copy_expert", "get_table_primary_key"]
