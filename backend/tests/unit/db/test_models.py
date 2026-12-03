"""App database: models, engine setup and the initial Alembic migration."""

import subprocess
import sys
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


@pytest.mark.parametrize("url", ["sqlite://", "sqlite:///:memory:"])
def test_upgrade_rejects_in_memory_sqlite(url: str) -> None:
    with pytest.raises(ValueError, match="in-memory"):
        upgrade_to_head(url)


def _constraint_names(engine: sa.Engine) -> dict[str, tuple[object, ...]]:
    """Primary key, unique and foreign key constraint names per table."""
    insp = sa.inspect(engine)
    return {
        table: (
            insp.get_pk_constraint(table)["name"],
            sorted(u["name"] or "" for u in insp.get_unique_constraints(table)),
            sorted(fk["name"] or "" for fk in insp.get_foreign_keys(table)),
        )
        for table in sorted(insp.get_table_names())
        if table != "alembic_version"
    }


def test_constraint_names_follow_convention_and_match_migration(tmp_path: Path) -> None:
    url = f"sqlite:///{tmp_path / 'app.db'}"
    upgrade_to_head(url)
    migrated = make_engine(url)
    created = make_engine("sqlite://")
    Base.metadata.create_all(created)
    try:
        migrated_names = _constraint_names(migrated)
        assert migrated_names == _constraint_names(created)
    finally:
        migrated.dispose()
        created.dispose()
    assert migrated_names["connections"][:2] == ("pk_connections", ["uq_connections_name"])
    assert migrated_names["pipeline_versions"][2] == ["fk_pipeline_versions_pipeline_id_pipelines"]
    # Multi-column unique constraints name every column (final review: was ..._pipeline_id).
    assert migrated_names["pipeline_versions"][1] == ["uq_pipeline_versions_pipeline_id_number"]


def test_importing_db_package_registers_models() -> None:
    # A fresh interpreter: in this process other tests have already imported the models.
    code = "import etl_studio.db as d; print(len(d.Base.metadata.tables))"
    out = subprocess.run(  # noqa: S603
        [sys.executable, "-c", code], capture_output=True, text=True, check=True
    )
    assert out.stdout.strip() == str(len(EXPECTED_TABLES))
