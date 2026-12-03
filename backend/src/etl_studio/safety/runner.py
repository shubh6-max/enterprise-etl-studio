"""Guarded runner: the one choke point every SQL statement passes through.

Python 3.12. Every statement goes guard -> execute -> exactly one audit row:
- `run` rejects (audited "rejected"), fails (audited "error") or succeeds (audited "ok").
- `check` is the guard alone; it audits only a rejection, so a passing check leaves no row.
- `raw_cursor` is for adapter-fixed statements (e.g. SHOWPLAN toggles); it is not audited.

A connection is opened per call and always closed. Writes commit; any error rolls back.
Secrets never leave this module: failure text goes through `redact_text`, and the original
exception is not chained (a driver message can quote the connection string).

Known limitations:
- An audit-write failure propagates (never swallowed), so if the app database is down after a
  statement committed, that statement has no audit row and the caller sees the audit error.
- `approval_id` (any operation) is stripped, and must name an existing approval row, else the
  statement is rejected before anything executes (the audit row then records no approval id).
  DEPLOY additionally requires one. Only existence is checked: matching the approval to the
  version's content hash is the approvals layer's job.
"""

import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass
from typing import Any, Protocol

from sqlalchemy.orm import Session, sessionmaker

from etl_studio.db.models import Approval, AuditLog
from etl_studio.logging import redact_text
from etl_studio.safety.sql_guard import (
    GuardContext,
    Operation,
    SqlRejected,
    check_statement,
    sql_hash,
)

NEEDS_APPROVAL = "This change needs an approval before it can run."


class DbApiConnection(Protocol):
    """The slice of a PEP 249 connection the runner uses (sqlite3 and pyodbc both fit)."""

    def cursor(self) -> Any: ...
    def commit(self) -> None: ...
    def rollback(self) -> None: ...
    def close(self) -> None: ...


@dataclass
class StatementResult:
    columns: list[str]
    rows: list[tuple[Any, ...]]
    rowcount: int
    duration_ms: int


class StatementFailed(Exception):
    """The database refused or failed the statement; `reason` is user-facing, secrets redacted."""

    def __init__(self, reason: str) -> None:
        reason = redact_text(reason)
        super().__init__(reason)
        self.reason = reason


def _elapsed_ms(started: float) -> int:
    return int((time.perf_counter() - started) * 1000)


class GuardedRunner:
    def __init__(
        self,
        connect: Callable[[], DbApiConnection],
        ctx: GuardContext,
        session_factory: sessionmaker[Session],
        user: str,
        connection_id: str,
    ) -> None:
        self._connect = connect
        self._ctx = ctx
        self._session_factory = session_factory
        self._user = user
        self._connection_id = connection_id

    def run(
        self,
        sql: str,
        operation: Operation,
        params: Sequence[Any] = (),
        approval_id: str | None = None,
    ) -> StatementResult:
        """Guard, execute and audit one statement; `?` placeholders bind from `params`."""
        started = time.perf_counter()
        approval_id = (approval_id or "").strip() or None  # blank means none
        audited_approval: str | None = None  # only an id known to exist may reach the audit FK
        try:
            # Both checks come before the guard and connect(), so nothing executes without them.
            if approval_id is not None:
                if not self._approval_exists(approval_id):
                    raise SqlRejected(NEEDS_APPROVAL)
                audited_approval = approval_id
            elif operation is Operation.DEPLOY:
                raise SqlRejected(NEEDS_APPROVAL)
            executed = check_statement(sql, operation, self._ctx)
        except SqlRejected as exc:
            self._audit(
                operation, sql, audited_approval, "rejected", _elapsed_ms(started), exc.reason
            )
            raise

        try:
            result = self._execute(executed, params, started)
        except Exception as exc:  # any driver error, including connect() failing
            failure = StatementFailed(str(exc) or type(exc).__name__)
        else:
            self._audit(operation, executed, approval_id, "ok", result.duration_ms)
            return result
        # Raised outside the except block, so no exception context (and its secrets) is chained.
        self._audit(operation, executed, approval_id, "error", _elapsed_ms(started), failure.reason)
        raise failure

    def check(self, sql: str, operation: Operation) -> str:
        """Guard only: return the SQL that would run, or raise SqlRejected (audited)."""
        started = time.perf_counter()
        try:
            return check_statement(sql, operation, self._ctx)
        except SqlRejected as exc:
            self._audit(operation, sql, None, "rejected", _elapsed_ms(started), exc.reason)
            raise

    @contextmanager
    def raw_cursor(self) -> Iterator[Any]:
        """Internal: a cursor for adapter-fixed statements. Commits on success, rolls back on
        error, always closes the connection. Not guarded and not audited."""
        with self._transaction() as conn:
            cursor = conn.cursor()
            try:
                yield cursor
            finally:
                cursor.close()

    @contextmanager
    def _transaction(self) -> Iterator[DbApiConnection]:
        conn = self._connect()
        try:
            yield conn
            conn.commit()
        except BaseException:
            # A failing rollback must not replace the error that caused it.
            with suppress(Exception):
                conn.rollback()
            raise
        finally:
            # By now the work is committed or rolled back, so a close failure is not an error.
            with suppress(Exception):
                conn.close()

    def _execute(self, sql: str, params: Sequence[Any], started: float) -> StatementResult:
        with self._transaction() as conn:
            cursor = conn.cursor()
            try:
                cursor.execute(sql, tuple(params))
                described = cursor.description  # None when the statement returns no result set
                columns = [str(d[0]) for d in described] if described else []
                rows = [tuple(r) for r in cursor.fetchall()] if described else []
                rowcount = int(cursor.rowcount)
            finally:
                cursor.close()
        # Timed after the commit, so duration covers the whole database round trip.
        return StatementResult(columns, rows, rowcount, _elapsed_ms(started))

    def _approval_exists(self, approval_id: str) -> bool:
        with self._session_factory() as session:
            return session.get(Approval, approval_id) is not None

    def _audit(
        self,
        operation: Operation,
        text: str,
        approval_id: str | None,
        outcome: str,
        duration_ms: int,
        error: str | None = None,
    ) -> None:
        """Write one audit row. `error` must already be redacted; `text` is redacted here."""
        text = redact_text(text)
        with self._session_factory() as session:
            session.add(
                AuditLog(
                    user=self._user,
                    connection_id=self._connection_id,
                    operation=operation.value,
                    sql_hash=sql_hash(text),
                    sql_text=text,
                    approval_id=approval_id,
                    duration_ms=duration_ms,
                    outcome=outcome,
                    error=error,
                )
            )
            session.commit()
