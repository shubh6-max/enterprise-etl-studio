"""Shared fixtures for app-database tests."""

from collections.abc import Iterator

import pytest
from sqlalchemy.orm import Session

from etl_studio.db import Base, make_engine, make_session_factory


@pytest.fixture
def session() -> Iterator[Session]:
    """A session on a throwaway in-memory SQLite database, schema built from the models."""
    engine = make_engine("sqlite://")
    Base.metadata.create_all(engine)
    with make_session_factory(engine)() as s:
        yield s
    engine.dispose()
