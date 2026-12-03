"""Request and response bodies."""

from datetime import UTC, datetime
from typing import Annotated, Any, Literal, Self

from pydantic import BaseModel, ConfigDict, StringConstraints, field_validator, model_validator

from etl_studio.adapters.sqlserver import SqlServerConfig

Name = Annotated[str, StringConstraints(strip_whitespace=True, min_length=1, max_length=100)]


class ConnectionIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: Name
    kind: Literal["sqlserver"]
    config: SqlServerConfig
    send_sample_rows: bool = True


class ConnectionPatch(BaseModel):
    """Partial update: only the fields sent are changed; none of them may be null."""

    model_config = ConfigDict(extra="forbid")

    name: Name | None = None
    config: SqlServerConfig | None = None
    send_sample_rows: bool | None = None

    @model_validator(mode="after")
    def _no_nulls(self) -> Self:
        for field in self.model_fields_set:
            if getattr(self, field) is None:
                raise ValueError(f"{field} can't be empty.")
        return self


class ConnectionOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    name: str
    kind: str
    config: dict[str, Any]
    send_sample_rows: bool
    created_by: str
    created_at: datetime

    @field_validator("created_at")
    @classmethod
    def _utc(cls, value: datetime) -> datetime:
        # SQLite hands back naive datetimes; they were stored as UTC.
        return value if value.tzinfo else value.replace(tzinfo=UTC)


class ConnectionCheckOut(BaseModel):
    ok: bool
    message: str
    server_version: str | None = None


class ProviderOut(BaseModel):
    name: str
    label: str
    configured: bool
    missing: list[str]
