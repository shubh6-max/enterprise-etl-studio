"""SQL Server adapter integration tests (Python 3.12).

Need a local SQL Server prepared with backend/scripts/sqlserver_setup.sql, and its connection
string for the app login in the ETL_SQLSERVER_DSN environment variable. Run with:
    .venv/Scripts/python.exe -m pytest backend/tests/integration -m sqlserver -q
Without the variable every test here is skipped (and deselected by default, see pyproject.toml).
"""

import os
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from sqlalchemy import select
from sqlalchemy.orm import Session, sessionmaker

from etl_studio.adapters.base import TableRef
from etl_studio.adapters.sqlserver import SqlServerAdapter
from etl_studio.db import make_engine, make_session_factory, upgrade_to_head
from etl_studio.db.models import AuditLog, Connection
from etl_studio.safety import StatementFailed

DSN_ENV = "ETL_SQLSERVER_DSN"
CONNECTION_ID = "conn-integration"
# The fixture tables hold 20 orders; the setup script is the source of truth for these numbers.
FIXTURE_ORDER_COUNT = 20

pytestmark = [
    pytest.mark.sqlserver,
    pytest.mark.skipif(not os.environ.get(DSN_ENV), reason=f"{DSN_ENV} is not set"),
]


@pytest.fixture
def session_factory(tmp_path: Path) -> Iterator[sessionmaker[Session]]:
    """A throwaway app database, migrated for real, holding the one connection row."""
    url = f"sqlite:///{(tmp_path / 'app.db').as_posix()}"
    upgrade_to_head(url)
    engine = make_engine(url)
    factory = make_session_factory(engine)
    with factory() as session:
        session.add(
            Connection(
                id=CONNECTION_ID,
                name="local-sqlserver",
                kind="sqlserver",
                config={
                    "dsn_env": DSN_ENV,
                    "target_database": "ETL_STUDIO",
                    "source_databases": ["ETL_STUDIO"],  # the target doubles as the only source
                },
                created_by="tester",
            )
        )
        session.commit()
    yield factory
    engine.dispose()


@pytest.fixture
def adapter(session_factory: sessionmaker[Session]) -> SqlServerAdapter:
    with session_factory() as session:
        conn = session.get(Connection, CONNECTION_ID)
    assert conn is not None
    return SqlServerAdapter.from_connection(conn, session_factory, "tester")


@pytest.fixture
def audit_rows(session_factory: sessionmaker[Session]) -> Callable[[], list[AuditLog]]:
    def rows() -> list[AuditLog]:
        with session_factory() as session:
            return list(session.scalars(select(AuditLog).order_by(AuditLog.at)))

    return rows


ORDERS = TableRef("ETL_STUDIO", "fixture", "orders")


def test_test_connection_ok(adapter: SqlServerAdapter) -> None:
    # Also proves that the runner's cursor.execute(sql, ()) (empty parameters) works under pyodbc.
    check = adapter.test_connection()
    assert check.ok and check.server_version


def test_catalog_search_finds_fixture_tables(adapter: SqlServerAdapter) -> None:
    names = {(t.schema, t.name) for t in adapter.catalog_search("order")}
    assert ("fixture", "orders") in names and ("fixture", "Order Lines") in names


def test_catalog_search_is_literal(adapter: SqlServerAdapter) -> None:
    assert adapter.catalog_search("%") == []  # no table name contains a percent sign


def test_describe_table_with_space_in_name(adapter: SqlServerAdapter) -> None:
    info = adapter.describe(TableRef("ETL_STUDIO", "fixture", "Order Lines"))
    assert [c.name for c in info.columns] == ["order_id", "line_no", "sku"]


def test_describe_reports_types_and_row_count(adapter: SqlServerAdapter) -> None:
    info = adapter.describe(ORDERS)
    assert [(c.name, c.data_type, c.nullable, c.ordinal) for c in info.columns] == [
        ("id", "int", False, 1),
        ("customer_id", "int", True, 2),
        ("amount", "decimal", True, 3),
        ("order_date", "date", True, 4),
    ]
    assert info.row_count == FIXTURE_ORDER_COUNT


def test_describe_unknown_table(adapter: SqlServerAdapter) -> None:
    with pytest.raises(ValueError, match="not found"):
        adapter.describe(TableRef("ETL_STUDIO", "fixture", "no_such_table"))


def test_sample_respects_n(adapter: SqlServerAdapter) -> None:
    assert len(adapter.sample(ORDERS, n=5).rows) == 5


def test_explain_valid_and_invalid(adapter: SqlServerAdapter) -> None:
    adapter.explain(
        "SELECT region, SUM(amount) FROM fixture.orders o "
        "JOIN fixture.customers c ON o.customer_id = c.id GROUP BY region"
    )
    with pytest.raises(StatementFailed):
        adapter.explain("SELECT * FROM fixture.no_such_table")


def test_explain_leaves_no_showplan_mode_behind(adapter: SqlServerAdapter) -> None:
    with pytest.raises(StatementFailed):
        adapter.explain("SELECT * FROM fixture.no_such_table")
    # With SHOWPLAN_XML still on, this would return one plan row instead of the table's rows.
    assert len(adapter.sample(ORDERS, n=5).rows) == 5


def test_every_call_is_audited(
    adapter: SqlServerAdapter, audit_rows: Callable[[], list[AuditLog]]
) -> None:
    adapter.sample(ORDERS)
    last = audit_rows()[-1]
    assert (last.outcome, last.operation, last.connection_id) == ("ok", "read", CONNECTION_ID)
    with pytest.raises(StatementFailed):
        adapter.sample(TableRef("ETL_STUDIO", "fixture", "no_such_table"))
    assert audit_rows()[-1].outcome == "error"
