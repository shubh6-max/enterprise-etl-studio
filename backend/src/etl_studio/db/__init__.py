"""App database: declarative base, engine/session factories, models and migrations."""

# Importing the package imports the models, so Base.metadata is always fully populated
# (e.g. for Base.metadata.create_all) without callers having to import models themselves.
from etl_studio.db import models
from etl_studio.db.base import Base, make_engine, make_session_factory
from etl_studio.db.migrate import upgrade_to_head

__all__ = ["Base", "make_engine", "make_session_factory", "models", "upgrade_to_head"]
