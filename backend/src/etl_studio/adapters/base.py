"""The target adapter protocol: everything the app asks of a target database, dialect-neutral.

Python 3.12. Adapters execute only through a `GuardedRunner`, so every statement is guarded and
audited. Later phases extend `TargetAdapter` (load_files, build_scratch, deploy, ...).
"""

from dataclasses import dataclass
from typing import Protocol

from etl_studio.safety import StatementResult
from etl_studio.safety.sql_guard import Operation


@dataclass(frozen=True)
class TableRef:
    """A table by name. `database=None` means the connection's target database."""

    database: str | None
    schema: str
    name: str


@dataclass
class ColumnInfo:
    name: str
    data_type: str
    nullable: bool
    ordinal: int


@dataclass
class TableInfo:
    ref: TableRef
    columns: list[ColumnInfo]
    row_count: int | None  # None when the database cannot say


@dataclass
class ConnectionCheck:
    """Outcome of a connection test; `message` is one plain sentence with no secrets."""

    ok: bool
    message: str
    server_version: str | None = None


class TargetAdapter(Protocol):
    dialect: str

    def test_connection(self) -> ConnectionCheck:
        """Check the connection. Never raises: a failure comes back as `ok=False`."""
        ...

    def catalog_search(self, query: str, limit: int = 20) -> list[TableRef]:
        """Tables whose name contains `query` (literal, case-insensitive), at most `limit`."""
        ...

    def describe(self, table: TableRef) -> TableInfo:
        """Columns and row count; ValueError if the table or its database is not available."""
        ...

    def sample(self, table: TableRef, n: int = 5) -> StatementResult:
        """The first `n` rows (1 to 1000); ValueError for a bad `n` or an unavailable database."""
        ...

    def explain(self, sql: str, operation: Operation = Operation.READ) -> None:
        """Compile `sql` without running it: returns if it is valid, else raises.

        Raises SqlRejected if the guard refuses it, StatementFailed if the database does.
        """
        ...
