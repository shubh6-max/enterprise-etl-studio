"""GuardedRunner tests, using sqlite3 as the DB-API connection (dialect "sqlite").

One sqlite3 connection (with a `scratch` database attached) is shared by every connection the
runner opens, because the runner connects per call and an in-memory database dies with its
connection. The proxy's close() is a no-op and every commit/rollback/close is recorded.
"""

import sqlite3
import traceback
from collections.abc import Callable, Iterator
from typing import Any

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session, sessionmaker

from etl_studio.db import Base, make_engine, make_session_factory
from etl_studio.db.models import Approval, AuditLog, Connection, Pipeline, PipelineVersion
from etl_studio.safety import DbApiConnection, GuardedRunner, StatementFailed, StatementResult
from etl_studio.safety.sql_guard import GuardContext, Operation, SqlRejected, sql_hash

CONNECTION_ID = "conn-1"
SQLITE_CTX = GuardContext(
    dialect="sqlite",
    target_schema="main",
    scratch_schema="scratch",
    approved_objects=frozenset({"main.t"}),
    row_limit=100,
)
TSQL_CTX = GuardContext(
    dialect="tsql", target_database="ETL_STUDIO", target_schema="etl", scratch_schema="scratch"
)


class SharedConnection:
    """Proxy over the one shared sqlite3 connection; close() only records the call."""

    def __init__(self, inner: sqlite3.Connection, calls: list[str]) -> None:
        self._inner = inner
        self._calls = calls

    def cursor(self) -> sqlite3.Cursor:
        return self._inner.cursor()

    def commit(self) -> None:
        self._calls.append("commit")
        self._inner.commit()

    def rollback(self) -> None:
        self._calls.append("rollback")
        self._inner.rollback()

    def close(self) -> None:
        self._calls.append("close")


@pytest.fixture
def calls() -> list[str]:
    """connect/commit/rollback/close, in the order the runner made them."""
    return []


@pytest.fixture
def connect(calls: list[str]) -> Iterator[Callable[[], DbApiConnection]]:
    db = sqlite3.connect(":memory:", check_same_thread=False)
    db.execute("ATTACH ':memory:' AS scratch")

    def _connect() -> DbApiConnection:
        calls.append("connect")
        return SharedConnection(db, calls)

    yield _connect
    db.close()


@pytest.fixture
def session_factory() -> Iterator[sessionmaker[Session]]:
    """App database with one connection row, so audit rows satisfy their foreign key."""
    engine = make_engine("sqlite://")
    Base.metadata.create_all(engine)
    factory = make_session_factory(engine)
    with factory() as s:
        s.add(
            Connection(
                id=CONNECTION_ID, name="test", kind="sqlserver", config={}, created_by="tester"
            )
        )
        s.commit()
    yield factory
    engine.dispose()


@pytest.fixture
def audit_rows(session_factory: sessionmaker[Session]) -> Callable[[], list[AuditLog]]:
    def _rows() -> list[AuditLog]:
        with session_factory() as s:
            return list(s.scalars(select(AuditLog)))  # no ORDER BY: sqlite scans in insert order

    return _rows


def _runner(
    connect: Callable[[], DbApiConnection],
    factory: sessionmaker[Session],
    ctx: GuardContext = SQLITE_CTX,
    connection_id: str = CONNECTION_ID,
) -> GuardedRunner:
    return GuardedRunner(connect, ctx, factory, user="tester", connection_id=connection_id)


@pytest.fixture
def runner(
    connect: Callable[[], DbApiConnection], session_factory: sessionmaker[Session]
) -> GuardedRunner:
    return _runner(connect, session_factory)


def _make_approval(factory: sessionmaker[Session]) -> str:
    with factory() as s:
        pipeline = Pipeline(
            name="p", connection_id=CONNECTION_ID, status="draft", created_by="tester"
        )
        s.add(pipeline)
        s.flush()
        version = PipelineVersion(
            pipeline_id=pipeline.id,
            number=1,
            spec={},
            models={},
            tests={},
            lineage={},
            docs={},
            content_hash="h",
            status="draft",
            created_by="tester",
        )
        s.add(version)
        s.flush()
        approval = Approval(
            pipeline_version_id=version.id,
            gate="enable",
            content_hash="h",
            decision="approve",
            decided_by="tester",
        )
        s.add(approval)
        s.commit()
        return approval.id


# --- run: read ---------------------------------------------------------------------------------


def test_read_returns_rows_and_audits_ok(
    runner: GuardedRunner, audit_rows: Callable[[], list[AuditLog]]
) -> None:
    res = runner.run("SELECT 1 AS a", Operation.READ)
    assert res.columns == ["a"] and res.rows == [(1,)]
    assert isinstance(res, StatementResult) and res.duration_ms >= 0
    (row,) = audit_rows()
    assert row.outcome == "ok" and row.operation == "read" and row.user == "tester"
    assert row.connection_id == CONNECTION_ID and row.error is None and row.approval_id is None
    assert row.sql_hash == sql_hash(row.sql_text)
    assert row.duration_ms == res.duration_ms
    # The executed (normalised, row-limited) SQL is audited, not the input.
    assert "LIMIT 100" in row.sql_text


def test_rows_are_plain_tuples_and_commit_closes(runner: GuardedRunner, calls: list[str]) -> None:
    res = runner.run("SELECT 1 AS a, 'x' AS b", Operation.READ)
    assert res.rows == [(1, "x")] and all(type(r) is tuple for r in res.rows)
    assert calls == ["connect", "commit", "close"]


def test_params_bind_with_question_marks(runner: GuardedRunner) -> None:
    res = runner.run("SELECT ? AS a, ? AS b", Operation.READ, params=(7, "x"))
    assert res.rows == [(7, "x")]


def test_guard_keeps_question_mark_placeholders_for_tsql(
    connect: Callable[[], DbApiConnection], session_factory: sessionmaker[Session]
) -> None:
    out = _runner(connect, session_factory, TSQL_CTX).check(
        "SELECT a FROM etl.t WHERE a = ? AND b = ?", Operation.READ
    )
    assert out.count("?") == 2


# --- run: writes -------------------------------------------------------------------------------


def test_scratch_write_commits(runner: GuardedRunner, calls: list[str]) -> None:
    runner.run("CREATE TABLE scratch.t (a INT)", Operation.SCRATCH_WRITE)
    res = runner.run("INSERT INTO scratch.t VALUES (?)", Operation.SCRATCH_WRITE, params=(5,))
    assert res.columns == [] and res.rows == [] and res.rowcount == 1
    assert runner.run("SELECT COUNT(*) FROM scratch.t", Operation.READ).rows == [(1,)]
    assert calls.count("commit") == 3 and "rollback" not in calls


def test_deploy_with_approval_runs_and_records_approval_id(
    runner: GuardedRunner,
    session_factory: sessionmaker[Session],
    audit_rows: Callable[[], list[AuditLog]],
) -> None:
    approval_id = _make_approval(session_factory)
    runner.run("CREATE TABLE main.t (a INT)", Operation.DEPLOY, approval_id=approval_id)
    (row,) = audit_rows()
    assert row.outcome == "ok" and row.operation == "deploy" and row.approval_id == approval_id


def test_deploy_requires_approval_id(
    runner: GuardedRunner, audit_rows: Callable[[], list[AuditLog]], calls: list[str]
) -> None:
    with pytest.raises(SqlRejected, match="approval") as e:
        runner.run("CREATE TABLE main.t (a INT)", Operation.DEPLOY)
    assert e.value.reason == "This change needs an approval before it can run."
    assert audit_rows()[-1].outcome == "rejected"
    assert calls == []  # not executed


def test_deploy_blank_approval_id_is_missing(
    runner: GuardedRunner, audit_rows: Callable[[], list[AuditLog]]
) -> None:
    with pytest.raises(SqlRejected, match="approval"):
        runner.run("CREATE TABLE main.t (a INT)", Operation.DEPLOY, approval_id="")
    (row,) = audit_rows()
    assert row.outcome == "rejected" and row.approval_id is None


@pytest.mark.parametrize(
    ("operation", "sql", "approval_id"),
    [
        (Operation.DEPLOY, "CREATE TABLE main.t (a INT)", "  "),  # whitespace is no approval
        (Operation.DEPLOY, "CREATE TABLE main.t (a INT)", "no-such-approval"),  # typo or stale id
        (Operation.READ, "SELECT 1 AS a", "no-such-approval"),
        (Operation.SCRATCH_WRITE, "CREATE TABLE scratch.t (a INT)", "no-such-approval"),
    ],
)
def test_unknown_approval_id_is_rejected_before_execution(
    runner: GuardedRunner,
    audit_rows: Callable[[], list[AuditLog]],
    calls: list[str],
    operation: Operation,
    sql: str,
    approval_id: str,
) -> None:
    with pytest.raises(SqlRejected) as e:
        runner.run(sql, operation, approval_id=approval_id)
    assert e.value.reason == "This change needs an approval before it can run."
    (row,) = audit_rows()  # exactly one row, and the FK did not trip on the bogus id
    assert row.outcome == "rejected" and row.operation == operation.value
    assert row.approval_id is None and row.sql_text == sql
    assert calls == []  # connect() was never called, so nothing ran or committed


def test_approval_id_is_stripped_before_lookup_and_audit(
    runner: GuardedRunner,
    session_factory: sessionmaker[Session],
    audit_rows: Callable[[], list[AuditLog]],
) -> None:
    approval_id = _make_approval(session_factory)
    runner.run("SELECT 1 AS a", Operation.READ, approval_id=f"  {approval_id}\n")
    (row,) = audit_rows()
    assert row.outcome == "ok" and row.approval_id == approval_id


# --- run: rejection and failure ----------------------------------------------------------------


def test_rejected_statement_is_audited_and_not_executed(
    runner: GuardedRunner, audit_rows: Callable[[], list[AuditLog]], calls: list[str]
) -> None:
    with pytest.raises(SqlRejected):
        runner.run("DROP TABLE main.t", Operation.READ)
    (row,) = audit_rows()
    assert row.outcome == "rejected" and row.operation == "read" and row.error
    assert row.sql_text == "DROP TABLE main.t"  # the input, since nothing was normalised
    assert row.sql_hash == sql_hash(row.sql_text)
    assert calls == []


def test_execution_error_is_audited_wrapped_and_rolled_back(
    runner: GuardedRunner, audit_rows: Callable[[], list[AuditLog]], calls: list[str]
) -> None:
    with pytest.raises(StatementFailed) as e:
        runner.run("SELECT * FROM missing_table", Operation.READ)
    assert "missing_table" in e.value.reason
    (row,) = audit_rows()
    assert row.outcome == "error" and row.error == e.value.reason
    assert calls == ["connect", "rollback", "close"]


def test_statement_failed_reason_redacts_password(
    session_factory: sessionmaker[Session], audit_rows: Callable[[], list[AuditLog]]
) -> None:
    def failing_connect() -> DbApiConnection:
        raise ConnectionError("login failed Server=x;PWD=hunter2")

    runner = _runner(failing_connect, session_factory)
    with pytest.raises(StatementFailed) as e:
        runner.run("SELECT 1", Operation.READ)
    assert "login failed" in e.value.reason and "hunter2" not in e.value.reason
    (row,) = audit_rows()
    assert row.outcome == "error" and "hunter2" not in (row.error or "")
    # Neither the exception chain nor the rendered traceback may carry the original text.
    assert "hunter2" not in "".join(traceback.format_exception(e.value))


def test_statement_failed_redacts_whatever_it_is_given() -> None:
    assert "hunter2" not in StatementFailed("bad Password=hunter2").reason


def test_audit_sql_text_is_redacted(
    runner: GuardedRunner, audit_rows: Callable[[], list[AuditLog]]
) -> None:
    runner.run("SELECT 'PWD=hunter2' AS a", Operation.READ)
    (row,) = audit_rows()
    assert "hunter2" not in row.sql_text and row.sql_hash == sql_hash(row.sql_text)


def test_audit_write_failure_propagates(
    connect: Callable[[], DbApiConnection], session_factory: sessionmaker[Session]
) -> None:
    broken = _runner(connect, session_factory, connection_id="no-such-connection")
    with pytest.raises(IntegrityError):  # foreign key on audit_log.connection_id
        broken.run("SELECT 1", Operation.READ)
    with pytest.raises(IntegrityError):
        broken.check("DROP TABLE main.t", Operation.READ)


def test_close_errors_do_not_mask_the_result(
    session_factory: sessionmaker[Session], audit_rows: Callable[[], list[AuditLog]]
) -> None:
    class BadClose(SharedConnection):
        def close(self) -> None:
            raise RuntimeError("close failed")

    db = sqlite3.connect(":memory:")
    runner = _runner(lambda: BadClose(db, []), session_factory)
    assert runner.run("SELECT 1 AS a", Operation.READ).rows == [(1,)]
    assert [r.outcome for r in audit_rows()] == ["ok"]
    db.close()


# --- check -------------------------------------------------------------------------------------


def test_check_pass_returns_normalised_sql_and_writes_no_audit_row(
    runner: GuardedRunner, audit_rows: Callable[[], list[AuditLog]], calls: list[str]
) -> None:
    out = runner.check("select 1 as a", Operation.READ)
    assert out == "SELECT 1 AS a LIMIT 100"
    assert audit_rows() == [] and calls == []


def test_check_rejection_is_audited(
    runner: GuardedRunner, audit_rows: Callable[[], list[AuditLog]], calls: list[str]
) -> None:
    with pytest.raises(SqlRejected):
        runner.check("DROP TABLE main.t", Operation.READ)
    (row,) = audit_rows()
    assert row.outcome == "rejected" and row.sql_text == "DROP TABLE main.t"
    assert calls == []


# --- raw_cursor --------------------------------------------------------------------------------


def test_raw_cursor_commits_closes_and_is_not_audited(
    runner: GuardedRunner, audit_rows: Callable[[], list[AuditLog]], calls: list[str]
) -> None:
    with runner.raw_cursor() as cur:
        cur.execute("CREATE TABLE scratch.r (a INT)")
    assert calls == ["connect", "commit", "close"]
    assert audit_rows() == []
    assert runner.run("SELECT COUNT(*) FROM scratch.r", Operation.READ).rows == [(0,)]


def test_raw_cursor_rolls_back_on_error_and_reraises(
    runner: GuardedRunner, audit_rows: Callable[[], list[AuditLog]], calls: list[str]
) -> None:
    with pytest.raises(sqlite3.OperationalError), runner.raw_cursor() as cur:
        cur.execute("SELECT * FROM missing_table")
    assert calls == ["connect", "rollback", "close"]
    assert audit_rows() == []


def test_raw_cursor_rolls_back_when_the_body_raises(
    runner: GuardedRunner, calls: list[str]
) -> None:
    def body() -> None:
        with runner.raw_cursor():
            raise KeyError("boom")

    with pytest.raises(KeyError):
        body()
    assert calls == ["connect", "rollback", "close"]


def test_public_names_are_exported() -> None:
    import etl_studio.safety as safety

    exported: dict[str, Any] = {n: getattr(safety, n) for n in safety.__all__}
    assert set(exported) == {
        "DbApiConnection",
        "GuardedRunner",
        "StatementFailed",
        "StatementResult",
    }
