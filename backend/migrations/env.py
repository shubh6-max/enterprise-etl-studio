"""Alembic environment for the app database."""

from alembic import context
from sqlalchemy import create_engine, pool

from etl_studio.config import get_settings
from etl_studio.db import models  # noqa: F401  (registers every table on Base.metadata)
from etl_studio.db.base import Base

config = context.config
target_metadata = Base.metadata


def _database_url() -> str:
    """`-x url=...` beats a URL set on the Config (upgrade_to_head), which beats the settings."""
    return (
        context.get_x_argument(as_dictionary=True).get("url")
        or config.get_main_option("sqlalchemy.url")
        or get_settings().app_db_url
    )


def run_migrations_offline() -> None:
    """Emit SQL to stdout instead of connecting (`alembic upgrade head --sql`)."""
    context.configure(
        url=_database_url(),
        target_metadata=target_metadata,
        literal_binds=True,
        render_as_batch=True,
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Migrate through a live connection."""
    # A plain engine, not make_engine(): batch migrations on SQLite need foreign keys off.
    engine = create_engine(_database_url(), poolclass=pool.NullPool)
    try:
        with engine.connect() as connection:
            context.configure(
                connection=connection,
                target_metadata=target_metadata,
                render_as_batch=True,  # SQLite cannot ALTER in place; batch mode rebuilds tables
            )
            with context.begin_transaction():
                context.run_migrations()
    finally:
        engine.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
