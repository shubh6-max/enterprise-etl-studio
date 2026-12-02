"""App database: models, engine setup and the initial Alembic migration."""

from pathlib import Path

import pytest
import sqlalchemy as sa
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from sqlalchemy.orm import Session

from etl_studio.db import Base, make_engine, upgrade_to_head
from etl_studio.db.models import Connection, Pipeline, PipelineVersion, Thread

EXPECTED_TABLES = {
    "connections",
    "threads",
    "pipelines",
    "pipeline_versions",
    "approvals",
    "deployments",
    "runs",
    "run_steps",
    "alerts",
    "audit_log",
    "llm_usage",
}


def _connection(name: str = "local") -> Connection:
    return Connection(name=name, kind="sqlserver", config={}, created_by="u")


def test_migration_creates_all_tables(tmp_path: Path) -> None:
    url = f"sqlite:///{tmp_path / 'app.db'}"
    upgrade_to_head(url)
    engine = make_engine(url)
    try:
        assert EXPECTED_TABLES <= set(sa.inspect(engine).get_table_names())
    finally:
        engine.dispose()


def test_upgrade_creates_missing_dir_and_ignores_cwd(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # The default URL is relative (./data/app.db) and the CWD is not the backend directory.
    monkeypatch.chdir(tmp_path)
    upgrade_to_head("sqlite:///./data/app.db")
    assert (tmp_path / "data" / "app.db").exists()


def test_models_and_migration_do_not_drift(tmp_path: Path) -> None:
    url = f"sqlite:///{tmp_path / 'app.db'}"
    upgrade_to_head(url)
    engine = make_engine(url)
    try:
        with engine.connect() as conn:
            diff = compare_metadata(MigrationContext.configure(conn), Base.metadata)
    finally:
        engine.dispose()
    assert diff == []


def test_version_number_unique_per_pipeline(session: Session) -> None:
    conn = _connection()
    session.add(conn)
    session.flush()
    pipeline = Pipeline(name="p", connection_id=conn.id, status="draft", created_by="u")
    session.add(pipeline)
    session.flush()
    for _ in range(2):
        session.add(
            PipelineVersion(
                pipeline_id=pipeline.id,
                number=1,
                spec={},
                models={},
                tests={},
                lineage={},
                docs={},
                content_hash="0" * 64,
                status="draft",
                created_by="u",
            )
        )
    with pytest.raises(sa.exc.IntegrityError):
        session.commit()


def test_connection_name_unique(session: Session) -> None:
    session.add_all([_connection("dup"), _connection("dup")])
    with pytest.raises(sa.exc.IntegrityError):
        session.commit()


def test_connection_config_roundtrips_json(session: Session) -> None:
    c = Connection(
        name="local", kind="sqlserver", config={"dsn_env": "ETL_SQLSERVER_DSN"}, created_by="u"
    )
    session.add(c)
    session.commit()
    session.expire_all()

    loaded = session.scalars(sa.select(Connection)).one()
    assert loaded.config["dsn_env"] == "ETL_SQLSERVER_DSN"
    assert loaded.send_sample_rows is True
    assert len(loaded.id) == 36
    assert loaded.created_at is not None


def test_sqlite_foreign_keys_enforced(session: Session) -> None:
    session.add(Thread(title="t", provider="groq", connection_id="missing", created_by="u"))
    with pytest.raises(sa.exc.IntegrityError):
        session.commit()
