"""Pick the adapter for a stored connection."""

from sqlalchemy.orm import Session, sessionmaker

from etl_studio.adapters.base import TargetAdapter
from etl_studio.adapters.sqlserver import SqlServerAdapter
from etl_studio.db.models import Connection


def build_adapter(
    conn: Connection, session_factory: sessionmaker[Session], user: str
) -> TargetAdapter:
    """Build the adapter for `conn.kind` (sqlserver; snowflake arrives in v2)."""
    if conn.kind == "sqlserver":
        return SqlServerAdapter.from_connection(conn, session_factory, user)
    if conn.kind == "snowflake":
        raise NotImplementedError("Snowflake connections arrive in v2.")
    raise ValueError(f"Connection kind {conn.kind} is not supported; use sqlserver.")
