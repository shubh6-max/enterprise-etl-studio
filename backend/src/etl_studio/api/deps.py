"""FastAPI dependencies: settings, app-DB sessions, acting user."""

from collections.abc import Iterator
from typing import Annotated

from fastapi import Depends, Header, Request
from sqlalchemy.orm import Session, sessionmaker

from etl_studio.config import Settings


def get_app_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


def get_session_factory(request: Request) -> sessionmaker[Session]:
    factory: sessionmaker[Session] = request.app.state.session_factory
    return factory


def get_session(
    factory: Annotated[sessionmaker[Session], Depends(get_session_factory)],
) -> Iterator[Session]:
    with factory() as session:
        yield session


def acting_user(
    settings: Annotated[Settings, Depends(get_app_settings)],
    x_acting_user: Annotated[str | None, Header()] = None,
) -> str:
    """Who is acting: the X-Acting-User header, else the configured default (no SSO in v1)."""
    return (x_acting_user or "").strip() or settings.acting_user


SettingsDep = Annotated[Settings, Depends(get_app_settings)]
SessionDep = Annotated[Session, Depends(get_session)]
SessionFactoryDep = Annotated[sessionmaker[Session], Depends(get_session_factory)]
UserDep = Annotated[str, Depends(acting_user)]
