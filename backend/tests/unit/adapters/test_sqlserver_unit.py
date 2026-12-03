"""SQL Server adapter unit tests: no SQL Server, no network.

Most tests use `FakeRunner`, which runs every statement through the real SQL guard (so the
adapter's SQL is proven to survive it) and answers from a canned responder. The `from_connection`
tests patch `pyodbc.connect` and use the real `GuardedRunner` against a throwaway app database.
"""

from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any

import pytest
from pydantic import ValidationError
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from etl_studio.adapters.base import ColumnInfo, ConnectionCheck, TableInfo, TableRef
from etl_studio.adapters.registry import build_adapter
from etl_studio.adapters.sqlserver import SqlServerAdapter, SqlServerConfig
from etl_studio.db import Base, make_engine, make_session_factory
from etl_studio.db.models import AuditLog, Connection
from etl_studio.safety import StatementFailed, StatementResult
from etl_studio.safety.sql_guard import GuardContext, Operation, SqlRejected, check_statement

DSN_ENV = "ETL_SQLSERVER_DSN"
CONFIG = SqlServerConfig(
    dsn_env=DSN_ENV, target_database="ETL_STUDIO", source_databases=["SalesDemo"]
)
CTX = GuardContext(
    dialect="tsql", target_database="ETL_STUDIO", target_schema="etl", scratch_schema="scratch"
)
# What pyodbc raises for a bad login: str(err) is a tuple repr that quotes the connection string.
PYODBC_LOGIN_ERROR = (
    "('28000', \"[28000] [Microsoft][ODBC Driver 18 for SQL Server][SQL Server]Login failed for "
    "user 'u'. (18456) (SQLDriverConnect)  Server=x;UID=u;Pwd=hunter2;\")"
)

Responder = Callable[[str, tuple[Any, ...]], tuple[list[str], list[tuple[Any, ...]]]]


@dataclass
class Call:
    sql: str
    operation: Operation
    params: tuple[Any, ...]


class FakeCursor:
    """Records executed SQL; raises `error` when asked to run `fail_on`."""

    def __init__(self, fail_on: str | None = None, error: Exception | None = None) -> None:
        self.executed: list[str] = []
        self._fail_on = fail_on
        self._error = error

    def execute(self, sql: str) -> None:
        self.executed.append(sql)
        if self._error is not None and sql == self._fail_on:
            raise self._error


class FakeRunner:
    """Stands in for GuardedRunner: guards with the real guard, answers from `responder`."""

    def __init__(self, responder: Responder | None = None, cursor: FakeCursor | None = None):
        self.calls: list[Call] = []
        self.cursor = cursor or FakeCursor()
        self.cursor_opens = 0
        self._responder: Responder = responder or (lambda sql, params: ([], []))

    def run(
        self,
        sql: str,
        operation: Operation,
        params: Sequence[Any] = (),
        approval_id: str | None = None,
    ) -> StatementResult:
        executed = check_statement(sql, operation, CTX)
        self.calls.append(Call(executed, operation, tuple(params)))
        columns, rows = self._responder(executed, tuple(params))
        return StatementResult(columns, rows, len(rows), 0)

    def check(self, sql: str, operation: Operation) -> str:
        return check_statement(sql, operation, CTX)

    @contextmanager
    def raw_cursor(self) -> Iterator[FakeCursor]:
        self.cursor_opens += 1
        yield self.cursor


def make_adapter(runner: FakeRunner, config: SqlServerConfig = CONFIG) -> SqlServerAdapter:
    return SqlServerAdapter(config, runner)  # type: ignore[arg-type]  # duck-typed runner


# ---- catalog_search ----


def test_catalog_search_binds_query_and_covers_configured_dbs() -> None:
    runner = FakeRunner()
    make_adapter(runner).catalog_search("ord")
    sqls = [c.sql for c in runner.calls]
    assert any("[SalesDemo].INFORMATION_SCHEMA.TABLES" in s for s in sqls)
    assert any("[ETL_STUDIO].INFORMATION_SCHEMA.TABLES" in s for s in sqls)
    assert all("ord" not in s for s in sqls)
    assert all(c.params == ("%ord%",) for c in runner.calls)
    assert all(c.operation is Operation.READ for c in runner.calls)


def test_catalog_search_escapes_like_wildcards_so_the_search_is_literal() -> None:
    runner = FakeRunner()
    make_adapter(runner).catalog_search("a_b%c[d!")
    assert [c.params for c in runner.calls] == [("%a!_b!%c![d!!%",)] * 2
    assert all("ESCAPE '!'" in c.sql for c in runner.calls)  # the guard kept the ESCAPE clause


def test_catalog_search_dedupes_databases_case_insensitively() -> None:
    config = SqlServerConfig(
        dsn_env=DSN_ENV, target_database="ETL_STUDIO", source_databases=["etl_studio", "Other"]
    )
    runner = FakeRunner()
    make_adapter(runner, config).catalog_search("x")
    dbs = [c.sql.split("FROM ")[1].split(".")[0] for c in runner.calls]
    assert dbs == ["[ETL_STUDIO]", "[Other]"]  # the target first, spelled as configured


def test_catalog_search_merges_results_and_applies_limit() -> None:
    def responder(sql: str, params: tuple[Any, ...]) -> tuple[list[str], list[tuple[Any, ...]]]:
        rows = [("dbo", "a"), ("dbo", "b")] if "[SalesDemo]" in sql else [("etl", "c")]
        return ["TABLE_SCHEMA", "TABLE_NAME"], rows

    adapter = make_adapter(FakeRunner(responder))
    assert adapter.catalog_search("x") == [
        TableRef("ETL_STUDIO", "etl", "c"),
        TableRef("SalesDemo", "dbo", "a"),
        TableRef("SalesDemo", "dbo", "b"),
    ]
    assert adapter.catalog_search("x", limit=2) == [
        TableRef("ETL_STUDIO", "etl", "c"),
        TableRef("SalesDemo", "dbo", "a"),
    ]


@pytest.mark.parametrize("limit", [0, -1])
def test_catalog_search_rejects_a_limit_below_one(limit: int) -> None:
    with pytest.raises(ValueError, match="limit"):
        make_adapter(FakeRunner()).catalog_search("x", limit=limit)


def test_catalog_search_quotes_database_names() -> None:
    config = SqlServerConfig(dsn_env=DSN_ENV, target_database="a]b", source_databases=[])
    runner = FakeRunner()
    make_adapter(runner, config).catalog_search("x")
    assert "[a]]b].INFORMATION_SCHEMA.TABLES" in runner.calls[0].sql


# ---- describe ----


def describe_responder(columns: list[tuple[Any, ...]], count: Any = 20) -> Responder:
    def responder(sql: str, params: tuple[Any, ...]) -> tuple[list[str], list[tuple[Any, ...]]]:
        if "INFORMATION_SCHEMA.COLUMNS" in sql:
            return ["COLUMN_NAME", "DATA_TYPE", "IS_NULLABLE", "ORDINAL_POSITION"], columns
        return ["rows"], [(count,)]

    return responder


def test_describe_rejects_unconfigured_database() -> None:
    with pytest.raises(ValueError, match="not configured"):
        make_adapter(FakeRunner()).describe(TableRef("Other", "dbo", "t"))


def test_describe_unconfigured_error_is_one_plain_sentence() -> None:
    with pytest.raises(ValueError) as err:
        make_adapter(FakeRunner()).describe(TableRef("Other", "dbo", "t"))
    assert str(err.value) == "Database Other is not configured as a source for this connection."


def test_describe_builds_table_info_with_bound_schema_and_name() -> None:
    columns = [("id", "int", "NO", 1), ("name", "nvarchar", "YES", 2)]
    runner = FakeRunner(describe_responder(columns))
    info = make_adapter(runner).describe(TableRef(None, "fixture", "Order Lines"))
    assert info == TableInfo(
        TableRef("ETL_STUDIO", "fixture", "Order Lines"),  # None resolves to the target database
        [ColumnInfo("id", "int", False, 1), ColumnInfo("name", "nvarchar", True, 2)],
        20,
    )
    assert all(c.params == ("fixture", "Order Lines") for c in runner.calls)
    assert all("Order Lines" not in c.sql and "fixture" not in c.sql for c in runner.calls)
    assert "ORDER BY ORDINAL_POSITION" in runner.calls[0].sql
    assert "[ETL_STUDIO].INFORMATION_SCHEMA.COLUMNS" in runner.calls[0].sql
    assert "[ETL_STUDIO].sys.partitions" in runner.calls[1].sql


def test_describe_allows_target_and_source_databases_case_insensitively() -> None:
    runner = FakeRunner(describe_responder([("id", "int", "NO", 1)]))
    adapter = make_adapter(runner)
    assert adapter.describe(TableRef("etl_studio", "etl", "t")).ref.database == "etl_studio"
    assert adapter.describe(TableRef("SALESDEMO", "dbo", "t")).ref.database == "SALESDEMO"
    assert "[SALESDEMO].INFORMATION_SCHEMA.COLUMNS" in runner.calls[-2].sql


def test_describe_unknown_table_raises_plain_error() -> None:
    adapter = make_adapter(FakeRunner(describe_responder([])))
    with pytest.raises(ValueError, match=r"Table ETL_STUDIO\.etl\.missing was not found"):
        adapter.describe(TableRef(None, "etl", "missing"))


def test_describe_row_count_is_none_when_unavailable() -> None:
    assert (
        make_adapter(FakeRunner(describe_responder([("id", "int", "NO", 1)], None)))
        .describe(TableRef(None, "etl", "t"))
        .row_count
        is None
    )

    def failing(sql: str, params: tuple[Any, ...]) -> tuple[list[str], list[tuple[Any, ...]]]:
        if "sys.partitions" in sql:
            raise StatementFailed("The SELECT permission was denied on sys.partitions.")
        return ["c"], [("id", "int", "NO", 1)]

    assert make_adapter(FakeRunner(failing)).describe(TableRef(None, "etl", "t")).row_count is None


# ---- sample ----


def test_sample_quotes_all_three_parts_and_limits_rows() -> None:
    runner = FakeRunner()
    make_adapter(runner).sample(TableRef("SalesDemo", "fixture", "Order Lines"), n=7)
    assert runner.calls[0].sql == "SELECT TOP 7 * FROM [SalesDemo].[fixture].[Order Lines]"
    assert runner.calls[0].operation is Operation.READ


def test_sample_defaults_to_the_target_database_and_five_rows() -> None:
    runner = FakeRunner()
    make_adapter(runner).sample(TableRef(None, "etl", "t"))
    assert runner.calls[0].sql == "SELECT TOP 5 * FROM [ETL_STUDIO].[etl].[t]"


def test_sample_quotes_identifiers_containing_brackets() -> None:
    runner = FakeRunner()
    make_adapter(runner).sample(TableRef(None, "e]tl", "t]; DROP TABLE x;--"))
    assert runner.calls[0].sql == "SELECT TOP 5 * FROM [ETL_STUDIO].[e]]tl].[t]]; DROP TABLE x;--]"


def test_sample_rejects_unconfigured_database() -> None:
    with pytest.raises(ValueError, match="not configured"):
        make_adapter(FakeRunner()).sample(TableRef("Other", "dbo", "t"))


@pytest.mark.parametrize("n", [0, -1, 1001, True, 2.5, "5", None])
def test_sample_rejects_invalid_n(n: Any) -> None:
    runner = FakeRunner()
    with pytest.raises(ValueError, match="1 to 1000"):
        make_adapter(runner).sample(TableRef(None, "etl", "t"), n=n)
    assert runner.calls == []


def test_sample_accepts_the_bounds() -> None:
    runner = FakeRunner()
    adapter = make_adapter(runner)
    adapter.sample(TableRef(None, "etl", "t"), n=1)
    adapter.sample(TableRef(None, "etl", "t"), n=1000)
    assert [c.sql.split()[2] for c in runner.calls] == ["1", "1000"]


# ---- explain ----


def test_explain_wraps_the_checked_statement_in_showplan_toggles() -> None:
    runner = FakeRunner()
    make_adapter(runner).explain("SELECT * FROM fixture.orders")
    assert runner.cursor.executed == [
        "SET SHOWPLAN_XML ON",
        "SELECT TOP 1000 * FROM fixture.orders",  # the guard's rendering, not the raw input
        "SET SHOWPLAN_XML OFF",
    ]


def test_explain_rejected_statement_never_opens_a_cursor() -> None:
    runner = FakeRunner()
    with pytest.raises(SqlRejected):
        make_adapter(runner).explain("DROP TABLE scratch.t")
    assert runner.cursor_opens == 0


def test_explain_driver_error_becomes_redacted_unchained_statement_failed() -> None:
    bad = "SELECT TOP 1000 * FROM fixture.no_such_table"
    runner = FakeRunner(cursor=FakeCursor(bad, Exception(PYODBC_LOGIN_ERROR)))
    with pytest.raises(StatementFailed) as err:
        make_adapter(runner).explain("SELECT * FROM fixture.no_such_table")
    assert "hunter2" not in err.value.reason and "hunter2" not in str(err.value)
    assert "Login failed" in err.value.reason  # the useful part survives redaction
    assert err.value.__cause__ is None and err.value.__context__ is None  # raw error not chained
    assert runner.cursor.executed[-1] == "SET SHOWPLAN_XML OFF"  # turned off despite the failure


def test_explain_driver_error_on_showplan_toggle_is_also_wrapped() -> None:
    runner = FakeRunner(cursor=FakeCursor("SET SHOWPLAN_XML ON", Exception(PYODBC_LOGIN_ERROR)))
    with pytest.raises(StatementFailed) as err:
        make_adapter(runner).explain("SELECT 1")
    assert "hunter2" not in err.value.reason


# ---- config ----


def test_config_rejects_connection_string_as_env_name() -> None:
    with pytest.raises(ValidationError):
        SqlServerConfig(dsn_env="Server=x;PWD=y", target_database="E", source_databases=[])


@pytest.mark.parametrize(
    ("overrides", "message"),
    [
        ({"target_schema": "scratch"}, "scratch schema must be different"),
        ({"target_schema": "SCRATCH"}, "scratch schema must be different"),
        ({"target_schema": "  "}, "target schema can't be blank"),
        ({"scratch_schema": ""}, "scratch schema can't be blank"),
        ({"target_database": " "}, "target database can't be blank"),
        ({"source_databases": ["Sales", " "]}, "source database names can't be blank"),
    ],
)
def test_config_rejects_settings_the_guard_cannot_use(
    overrides: dict[str, Any], message: str
) -> None:
    # Final review Important 1: these used to be stored, then 500 on every adapter call.
    base: dict[str, Any] = {
        "dsn_env": "ETL_SQLSERVER_DSN",
        "target_database": "E",
        "source_databases": [],
    }
    with pytest.raises(ValidationError, match=message):
        SqlServerConfig(**{**base, **overrides})


@pytest.mark.parametrize("name", ["", "lower", "1DSN", "A-B", "A B", "A\n"])
def test_config_rejects_malformed_env_names(name: str) -> None:
    with pytest.raises(ValidationError):
        SqlServerConfig(dsn_env=name, target_database="E", source_databases=[])


def test_config_defaults() -> None:
    config = SqlServerConfig(dsn_env="_A1", target_database="E", source_databases=[])
    assert (config.target_schema, config.scratch_schema, config.file_folder) == (
        "etl",
        "scratch",
        None,
    )


# ---- from_connection, test_connection (real GuardedRunner, pyodbc patched) ----


class FakeDbCursor:
    description = [("",)]
    rowcount = -1

    def __init__(self, conn: "FakeDbConnection") -> None:
        self._conn = conn

    def execute(self, sql: str, params: tuple[Any, ...]) -> None:
        self._conn.executed.append((sql, params))

    def fetchall(self) -> list[tuple[Any, ...]]:
        return self._conn.rows

    def close(self) -> None:
        pass


class FakeDbConnection:
    def __init__(self, rows: list[tuple[Any, ...]]) -> None:
        self.rows = rows
        self.executed: list[tuple[str, tuple[Any, ...]]] = []
        self.closed = False

    def cursor(self) -> FakeDbCursor:
        return FakeDbCursor(self)

    def commit(self) -> None:
        pass

    def rollback(self) -> None:
        pass

    def close(self) -> None:
        self.closed = True


def raise_(exc: Exception) -> Callable[..., Any]:
    def _raise(*args: Any, **kwargs: Any) -> Any:
        raise exc

    return _raise


@pytest.fixture
def session_factory() -> Iterator[sessionmaker[Session]]:
    engine = make_engine("sqlite://")
    Base.metadata.create_all(engine)
    factory = make_session_factory(engine)
    with factory() as s:
        s.add(Connection(id="conn-1", name="t", kind="sqlserver", config={}, created_by="u"))
        s.commit()
    yield factory
    engine.dispose()


def conn_row(kind: str = "sqlserver", **config: Any) -> Connection:
    cfg = {
        "dsn_env": DSN_ENV,
        "target_database": "ETL_STUDIO",
        "source_databases": ["SalesDemo"],
    } | config
    return Connection(id="conn-1", name="t", kind=kind, config=cfg, created_by="u")


def audit_rows(factory: sessionmaker[Session]) -> list[AuditLog]:
    with factory() as s:
        return list(s.scalars(select(AuditLog).order_by(AuditLog.at)))


def test_connection_missing_env_var(
    monkeypatch: pytest.MonkeyPatch, session_factory: sessionmaker[Session]
) -> None:
    monkeypatch.delenv(DSN_ENV, raising=False)
    monkeypatch.setattr("pyodbc.connect", lambda *a, **k: pytest.fail("connect was called"))
    check = SqlServerAdapter.from_connection(conn_row(), session_factory, "u").test_connection()
    assert check == ConnectionCheck(
        False, f"Set the environment variable {DSN_ENV} to the SQL Server connection string."
    )
    assert audit_rows(session_factory) == []


def test_connection_blank_env_var_counts_as_missing(
    monkeypatch: pytest.MonkeyPatch, session_factory: sessionmaker[Session]
) -> None:
    monkeypatch.setenv(DSN_ENV, "   ")
    monkeypatch.setattr("pyodbc.connect", lambda *a, **k: pytest.fail("connect was called"))
    check = SqlServerAdapter.from_connection(conn_row(), session_factory, "u").test_connection()
    assert not check.ok and DSN_ENV in check.message


def test_connection_error_hides_secrets(
    monkeypatch: pytest.MonkeyPatch, session_factory: sessionmaker[Session]
) -> None:
    monkeypatch.setenv(DSN_ENV, "Server=x;UID=u;PWD=hunter2")
    monkeypatch.setattr(
        "pyodbc.connect", raise_(Exception("Login failed. Server=x;UID=u;PWD=hunter2"))
    )
    check = SqlServerAdapter.from_connection(conn_row(), session_factory, "u").test_connection()
    assert not check.ok and "hunter2" not in check.message
    assert check.message.startswith("Could not connect to SQL Server: Login failed")


def test_connection_error_hides_password_inside_a_pyodbc_tuple_message(
    monkeypatch: pytest.MonkeyPatch, session_factory: sessionmaker[Session]
) -> None:
    monkeypatch.setenv(DSN_ENV, "Server=x;UID=u;Pwd=hunter2")
    monkeypatch.setattr("pyodbc.connect", raise_(Exception(PYODBC_LOGIN_ERROR)))
    check = SqlServerAdapter.from_connection(conn_row(), session_factory, "u").test_connection()
    assert not check.ok and "hunter2" not in check.message
    assert "Login failed" in check.message and check.message.endswith(".")
    assert ".." not in check.message and "\n" not in check.message
    (row,) = audit_rows(session_factory)  # the failed test is audited, and the audit is clean too
    assert row.outcome == "error"
    assert "hunter2" not in (row.error or "") and "hunter2" not in row.sql_text


def test_connection_ok_reports_server_version_and_runs_with_empty_params(
    monkeypatch: pytest.MonkeyPatch, session_factory: sessionmaker[Session]
) -> None:
    version = "Microsoft SQL Server 2022 (RTM) - 16.0.1000.6 (X64)"
    fake = FakeDbConnection([(f"{version} \n\tOct  8 2022 05:58:25 \n\tCopyright (C) 2022",)])
    seen: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    def connect(*args: Any, **kwargs: Any) -> FakeDbConnection:
        seen.append((args, kwargs))
        return fake

    monkeypatch.setenv(DSN_ENV, "Server=x;UID=u;PWD=hunter2")
    monkeypatch.setattr("pyodbc.connect", connect)
    check = SqlServerAdapter.from_connection(conn_row(), session_factory, "u").test_connection()
    assert check == ConnectionCheck(True, "Connected to SQL Server.", version)
    assert seen == [(("Server=x;UID=u;PWD=hunter2",), {"timeout": 10})]
    assert fake.executed == [
        ("SELECT TOP 1000 @@VERSION", ())
    ]  # empty params tuple, as pyodbc gets
    assert fake.closed
    (row,) = audit_rows(session_factory)
    assert (row.outcome, row.operation, row.user, row.connection_id) == (
        "ok",
        "read",
        "u",
        "conn-1",
    )


def test_connection_unexpected_failure_never_escapes(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(sql: str, params: tuple[Any, ...]) -> tuple[list[str], list[tuple[Any, ...]]]:
        raise RuntimeError("audit store down Pwd=hunter2")  # e.g. the app database is unavailable

    monkeypatch.setenv(DSN_ENV, "Server=x;UID=u;PWD=hunter2")
    check = make_adapter(FakeRunner(boom)).test_connection()
    assert not check.ok and "hunter2" not in check.message and "RuntimeError" in check.message


def test_other_calls_without_the_env_var_fail_with_the_fix_not_a_key_error(
    monkeypatch: pytest.MonkeyPatch, session_factory: sessionmaker[Session]
) -> None:
    monkeypatch.delenv(DSN_ENV, raising=False)
    adapter = SqlServerAdapter.from_connection(conn_row(), session_factory, "u")
    with pytest.raises(StatementFailed, match=f"Set the environment variable {DSN_ENV}"):
        adapter.catalog_search("x")


def test_from_connection_builds_guard_context_from_config(
    monkeypatch: pytest.MonkeyPatch, session_factory: sessionmaker[Session]
) -> None:
    # With scratch_schema="stage", a scratch write to `scratch` is rejected and one to `stage`
    # runs: the guard context carries the configured schema, and audit rows carry conn.id.
    adapter = SqlServerAdapter.from_connection(
        conn_row(scratch_schema="stage", target_schema="gold"), session_factory, "u"
    )
    assert adapter.dialect == "tsql"
    with pytest.raises(SqlRejected):
        adapter._runner.run("CREATE TABLE scratch.t (a INT)", Operation.SCRATCH_WRITE)
    assert audit_rows(session_factory)[0].connection_id == "conn-1"
    monkeypatch.setattr("pyodbc.connect", lambda *a, **k: FakeDbConnection([]))
    monkeypatch.setenv(DSN_ENV, "x")
    adapter._runner.run("CREATE TABLE stage.t (a INT)", Operation.SCRATCH_WRITE)


def test_from_connection_rejects_a_malformed_config(
    session_factory: sessionmaker[Session],
) -> None:
    with pytest.raises(ValidationError):
        SqlServerAdapter.from_connection(conn_row(dsn_env="not an env name"), session_factory, "u")


# ---- registry ----


def test_registry_builds_sqlserver_adapter(session_factory: sessionmaker[Session]) -> None:
    assert isinstance(build_adapter(conn_row(), session_factory, "u"), SqlServerAdapter)


def test_registry_snowflake_not_yet(session_factory: sessionmaker[Session]) -> None:
    with pytest.raises(NotImplementedError, match="v2"):
        build_adapter(conn_row(kind="snowflake"), session_factory, "u")


def test_registry_unknown_kind_is_a_plain_value_error(
    session_factory: sessionmaker[Session],
) -> None:
    with pytest.raises(ValueError) as err:
        build_adapter(conn_row(kind="oracle"), session_factory, "u")
    assert str(err.value) == "Connection kind oracle is not supported; use sqlserver."
