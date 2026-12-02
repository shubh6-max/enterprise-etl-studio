"""ORM models for the app database (connections, pipelines, approvals, runs, audit, usage).

Enumerated fields (status, kind, gate, decision, trigger, outcome) are plain strings in v1; the
allowed values are noted per column and enforced by the application, not by the database.
There is no users table: users are recorded as strings until SSO arrives.
"""

from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from sqlalchemy import ForeignKey, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, MappedColumn, mapped_column

from etl_studio.db.base import Base


def _new_id() -> str:
    return str(uuid4())


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _pk() -> MappedColumn[Any]:
    return mapped_column(String(36), primary_key=True, default=_new_id)


def _fk(target: str, *, nullable: bool = False) -> MappedColumn[Any]:
    return mapped_column(String(36), ForeignKey(target), nullable=nullable)


def _now() -> MappedColumn[Any]:
    return mapped_column(default=_utcnow)


class Connection(Base):
    __tablename__ = "connections"

    id: Mapped[str] = _pk()
    name: Mapped[str] = mapped_column(unique=True)
    kind: Mapped[str]  # sqlserver | snowflake
    config: Mapped[dict[str, Any]]
    send_sample_rows: Mapped[bool] = mapped_column(default=True)
    created_by: Mapped[str]
    created_at: Mapped[datetime] = _now()


class Thread(Base):
    __tablename__ = "threads"

    id: Mapped[str] = _pk()
    title: Mapped[str]
    provider: Mapped[str]
    connection_id: Mapped[str] = _fk("connections.id")
    created_by: Mapped[str]
    created_at: Mapped[datetime] = _now()


class Pipeline(Base):
    __tablename__ = "pipelines"

    id: Mapped[str] = _pk()
    name: Mapped[str]
    connection_id: Mapped[str] = _fk("connections.id")
    status: Mapped[str]  # draft | deployed | paused | failed
    # Plain column, no FK: a FK here would make pipelines and pipeline_versions circular.
    current_version_id: Mapped[str | None] = mapped_column(String(36))
    created_by: Mapped[str]
    created_at: Mapped[datetime] = _now()


class PipelineVersion(Base):
    __tablename__ = "pipeline_versions"
    __table_args__ = (UniqueConstraint("pipeline_id", "number"),)

    id: Mapped[str] = _pk()
    pipeline_id: Mapped[str] = _fk("pipelines.id")
    number: Mapped[int]
    spec: Mapped[dict[str, Any]]
    models: Mapped[dict[str, Any]]
    tests: Mapped[dict[str, Any]]
    lineage: Mapped[dict[str, Any]]
    docs: Mapped[dict[str, Any]]
    content_hash: Mapped[str] = mapped_column(String(64))
    status: Mapped[str]
    created_by: Mapped[str]
    created_at: Mapped[datetime] = _now()


class Approval(Base):
    __tablename__ = "approvals"

    id: Mapped[str] = _pk()
    pipeline_version_id: Mapped[str] = _fk("pipeline_versions.id")
    gate: Mapped[str]  # review | enable
    content_hash: Mapped[str] = mapped_column(String(64))
    decision: Mapped[str]  # approve | changes | edit
    comment: Mapped[str | None] = mapped_column(Text)
    decided_by: Mapped[str]
    decided_at: Mapped[datetime] = _now()


class Deployment(Base):
    __tablename__ = "deployments"

    id: Mapped[str] = _pk()
    pipeline_version_id: Mapped[str] = _fk("pipeline_versions.id")
    approval_id: Mapped[str] = _fk("approvals.id")
    status: Mapped[str]
    started_at: Mapped[datetime] = _now()
    finished_at: Mapped[datetime | None]
    error: Mapped[str | None] = mapped_column(Text)


class Run(Base):
    __tablename__ = "runs"

    id: Mapped[str] = _pk()
    pipeline_id: Mapped[str] = _fk("pipelines.id")
    pipeline_version_id: Mapped[str] = _fk("pipeline_versions.id")
    trigger: Mapped[str]  # schedule | manual
    status: Mapped[str]
    started_at: Mapped[datetime] = _now()
    finished_at: Mapped[datetime | None]
    error: Mapped[str | None] = mapped_column(Text)


class RunStep(Base):
    __tablename__ = "run_steps"

    id: Mapped[str] = _pk()
    run_id: Mapped[str] = _fk("runs.id")
    model_name: Mapped[str]
    status: Mapped[str]
    rows_affected: Mapped[int | None]
    started_at: Mapped[datetime] = _now()
    finished_at: Mapped[datetime | None]
    error: Mapped[str | None] = mapped_column(Text)


class Alert(Base):
    __tablename__ = "alerts"

    id: Mapped[str] = _pk()
    pipeline_id: Mapped[str] = _fk("pipelines.id")
    run_id: Mapped[str | None] = _fk("runs.id", nullable=True)
    kind: Mapped[str]  # failure | stale | test_failed
    message: Mapped[str] = mapped_column(Text)
    created_at: Mapped[datetime] = _now()
    acknowledged_at: Mapped[datetime | None]


class AuditLog(Base):
    """One row per statement executed against a target connection."""

    __tablename__ = "audit_log"

    id: Mapped[str] = _pk()
    at: Mapped[datetime] = _now()
    user: Mapped[str]
    connection_id: Mapped[str] = _fk("connections.id")
    operation: Mapped[str]
    sql_hash: Mapped[str] = mapped_column(String(64))
    sql_text: Mapped[str] = mapped_column(Text)
    approval_id: Mapped[str | None] = _fk("approvals.id", nullable=True)
    duration_ms: Mapped[int]
    outcome: Mapped[str]  # ok | error | rejected
    error: Mapped[str | None] = mapped_column(Text)


class LlmUsage(Base):
    __tablename__ = "llm_usage"

    id: Mapped[str] = _pk()
    at: Mapped[datetime] = _now()
    thread_id: Mapped[str | None] = _fk("threads.id", nullable=True)
    stage: Mapped[str]
    provider: Mapped[str]
    model: Mapped[str]
    input_tokens: Mapped[int]
    output_tokens: Mapped[int]
