"""SQL Server target adapter (T-SQL over pyodbc).

Python 3.12. Every statement goes through a `GuardedRunner`, so it is guarded and audited.
Identifiers are always quoted with `quote_ident` and values are always bound parameters, except
the validated integer in `sample`'s TOP: the guard rewrites a bound `TOP (?)` to its row limit.

Known limitations:
- `sample` and `catalog_search` are bounded by the guard's row limit (1000 by default).
- Database names compare with an ASCII-only case fold, like the guard.
- `explain` statements are guarded but not audited (the SHOWPLAN toggles use `raw_cursor`).
"""

import os
import string
from contextlib import suppress
from dataclasses import replace
from typing import Any, Self

import pyodbc  # type: ignore[import-not-found]  # ships pyodbc.pyi but no py.typed
from pydantic import BaseModel, Field, model_validator
from sqlalchemy.orm import Session, sessionmaker

from etl_studio.adapters.base import ColumnInfo, ConnectionCheck, TableInfo, TableRef
from etl_studio.db.models import Connection
from etl_studio.safety import DbApiConnection, GuardedRunner, StatementFailed, StatementResult
from etl_studio.safety.sql_guard import GuardContext, Operation, quote_ident

_DIALECT = "tsql"
_LOGIN_TIMEOUT_SECONDS = 10
MAX_SAMPLE_ROWS = 1000
# `!` rather than `\` as the LIKE escape character: the guard's SQL renderer mangles ESCAPE '\'.
_LIKE_ESCAPE = "!"
# Same ASCII-only fold as the SQL guard, so look-alike letters never match a configured name.
_ASCII_LOWER = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)


class SqlServerConfig(BaseModel):
    """Stored in `Connection.config`. Holds the *name* of the env var with the connection string."""

    dsn_env: str = Field(pattern=r"^[A-Z_][A-Z0-9_]*$")
    target_database: str
    target_schema: str = "etl"
    scratch_schema: str = "scratch"
    source_databases: list[str]
    file_folder: str | None = None

    @model_validator(mode="after")
    def _usable_by_guard(self) -> Self:
        # Mirrors GuardContext's checks so a bad config is a 422 at save time, not a 500 later.
        for label, value in (
            ("target database", self.target_database),
            ("target schema", self.target_schema),
            ("scratch schema", self.scratch_schema),
        ):
            if not value.strip():
                raise ValueError(f"The {label} can't be blank.")
        if any(not db.strip() for db in self.source_databases):
            raise ValueError("The source database names can't be blank.")
        if _fold(self.scratch_schema) == _fold(self.target_schema):
            raise ValueError("The scratch schema must be different from the target schema.")
        return self


def _fold(name: str) -> str:
    return name.translate(_ASCII_LOWER)


def _qi(name: str) -> str:
    return quote_ident(name, _DIALECT)


def _escape_like(text: str) -> str:
    """Make `text` match literally in a LIKE pattern that uses ESCAPE '!'."""
    for char in (_LIKE_ESCAPE, "%", "_", "["):  # the escape character itself goes first
        text = text.replace(char, _LIKE_ESCAPE + char)
    return text


def _missing_dsn(env_name: str) -> str:
    return f"Set the environment variable {env_name} to the SQL Server connection string."


def _connect(config: SqlServerConfig) -> DbApiConnection:
    dsn = os.environ.get(config.dsn_env, "")
    if not dsn.strip():
        # The runner turns this into a StatementFailed, so callers see the fix, not a KeyError.
        raise RuntimeError(_missing_dsn(config.dsn_env))
    conn: DbApiConnection = pyodbc.connect(dsn, timeout=_LOGIN_TIMEOUT_SECONDS)
    return conn


class SqlServerAdapter:
    dialect = _DIALECT

    def __init__(self, config: SqlServerConfig, runner: GuardedRunner) -> None:
        self._config = config
        self._runner = runner
        # The target first, then the sources, each database once however it is cased.
        unique: dict[str, str] = {}
        for db in (config.target_database, *config.source_databases):
            unique.setdefault(_fold(db), db)
        self._databases = list(unique.values())

    @classmethod
    def from_connection(
        cls, conn: Connection, session_factory: sessionmaker[Session], user: str
    ) -> Self:
        config = SqlServerConfig.model_validate(conn.config)
        ctx = GuardContext(
            dialect=_DIALECT,
            target_database=config.target_database,
            target_schema=config.target_schema,
            scratch_schema=config.scratch_schema,
        )
        runner = GuardedRunner(lambda: _connect(config), ctx, session_factory, user, conn.id)
        return cls(config, runner)

    def test_connection(self) -> ConnectionCheck:
        env_name = self._config.dsn_env
        if not os.environ.get(env_name, "").strip():
            return ConnectionCheck(False, _missing_dsn(env_name))
        try:
            result = self._runner.run("SELECT @@VERSION", Operation.READ)
        except StatementFailed as exc:  # exc.reason is already redacted
            detail = " ".join(exc.reason.split()).rstrip(". ")
            return ConnectionCheck(
                False,
                f"Could not connect to SQL Server: {detail}; check the connection string in "
                f"{env_name} and that the server is reachable.",
            )
        except Exception as exc:  # never let anything raw escape; its text may hold a secret
            return ConnectionCheck(
                False,
                f"Could not test the connection because of an unexpected {type(exc).__name__} "
                "error; try again or contact your administrator.",
            )
        # @@VERSION is a multi-line banner; the first line names the product and version.
        banner = str(result.rows[0][0]) if result.rows and result.rows[0][0] else ""
        version = banner.strip().split("\n")[0].strip()
        return ConnectionCheck(True, "Connected to SQL Server.", version or None)

    def catalog_search(self, query: str, limit: int = 20) -> list[TableRef]:
        if limit < 1:
            raise ValueError("limit must be at least 1.")
        pattern = f"%{_escape_like(query)}%"
        found: list[TableRef] = []
        for db in self._databases:
            # S608 is a false positive: the database goes through quote_ident, the text is bound.
            sql = (
                f"SELECT TABLE_SCHEMA, TABLE_NAME FROM {_qi(db)}.INFORMATION_SCHEMA.TABLES "  # noqa: S608
                f"WHERE TABLE_NAME LIKE ? ESCAPE '{_LIKE_ESCAPE}' ORDER BY TABLE_SCHEMA, TABLE_NAME"
            )
            result = self._runner.run(sql, Operation.READ, params=(pattern,))
            found += [TableRef(db, str(schema), str(name)) for schema, name in result.rows]
        return found[:limit]

    def describe(self, table: TableRef) -> TableInfo:
        db = self._resolve_database(table)
        # S608 is a false positive: the database goes through quote_ident, the rest is bound.
        columns_sql = (
            "SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE, ORDINAL_POSITION "  # noqa: S608
            f"FROM {_qi(db)}.INFORMATION_SCHEMA.COLUMNS "
            "WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION"
        )
        result = self._runner.run(columns_sql, Operation.READ, params=(table.schema, table.name))
        if not result.rows:
            raise ValueError(f"Table {db}.{table.schema}.{table.name} was not found.")
        columns = [
            ColumnInfo(str(name), str(data_type), nullable == "YES", int(ordinal))
            for name, data_type, nullable, ordinal in result.rows
        ]
        return TableInfo(replace(table, database=db), columns, self._row_count(db, table))

    def sample(self, table: TableRef, n: int = 5) -> StatementResult:
        if isinstance(n, bool) or not isinstance(n, int) or not 1 <= n <= MAX_SAMPLE_ROWS:
            raise ValueError(f"n must be a whole number from 1 to {MAX_SAMPLE_ROWS}.")
        db = self._resolve_database(table)
        name = ".".join(_qi(part) for part in (db, table.schema, table.name))
        # S608 is a false positive: identifiers go through quote_ident and n is a validated int
        # (not bound: see the module docstring).
        sql = f"SELECT TOP ({n}) * FROM {name}"  # noqa: S608
        return self._runner.run(sql, Operation.READ)

    def explain(self, sql: str, operation: Operation = Operation.READ) -> None:
        executed = self._runner.check(sql, operation)  # raises SqlRejected (audited) if refused
        failure: StatementFailed | None = None
        try:
            with self._runner.raw_cursor() as cursor:
                cursor.execute("SET SHOWPLAN_XML ON")
                try:
                    cursor.execute(executed)  # compiles and returns the plan; runs nothing
                finally:
                    # raw_cursor closes the connection, but ODBC pooling can hand the session to
                    # the next caller, so switch plan mode off explicitly. A failure here must
                    # not hide the statement's own error.
                    with suppress(Exception):
                        cursor.execute("SET SHOWPLAN_XML OFF")
        except Exception as exc:  # any driver error, including connect() failing
            failure = StatementFailed(str(exc) or type(exc).__name__)
        # Raised outside the except block, so the raw driver error (which can quote the
        # connection string) is not chained.
        if failure is not None:
            raise failure

    def _resolve_database(self, table: TableRef) -> str:
        db = self._config.target_database if table.database is None else table.database
        if _fold(db) not in {_fold(d) for d in self._databases}:
            raise ValueError(f"Database {db} is not configured as a source for this connection.")
        return db

    def _row_count(self, db: str, table: TableRef) -> int | None:
        prefix = _qi(db)
        # S608 is a false positive: the database goes through quote_ident, the rest is bound.
        sql = (
            f"SELECT SUM(p.rows) FROM {prefix}.sys.partitions AS p "  # noqa: S608
            f"JOIN {prefix}.sys.tables AS t ON p.object_id = t.object_id "
            f"JOIN {prefix}.sys.schemas AS s ON t.schema_id = s.schema_id "
            "WHERE s.name = ? AND t.name = ? AND p.index_id IN (0, 1)"
        )
        try:
            result = self._runner.run(sql, Operation.READ, params=(table.schema, table.name))
        except StatementFailed:
            return None  # e.g. no permission on the catalog views: the count is optional
        value: Any = result.rows[0][0] if result.rows else None
        return None if value is None else int(value)
