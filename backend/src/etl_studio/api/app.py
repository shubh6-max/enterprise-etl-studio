"""FastAPI application factory.

Run locally:
    .venv/Scripts/python.exe -m uvicorn etl_studio.api.app:create_app --factory --reload
"""

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from etl_studio.api.routes import connections, health, llm
from etl_studio.config import Settings, get_settings
from etl_studio.db import make_engine, make_session_factory, upgrade_to_head
from etl_studio.logging import configure_logging

_DSN_HINT = "Enter the name of an environment variable, not the connection string itself."


async def _validation_error(_: Request, exc: Exception) -> JSONResponse:
    """422 without echoing what was sent: a mistyped field can hold a password or DSN."""
    if not isinstance(exc, RequestValidationError):  # registered for this type only
        raise exc
    errors = []
    for err in exc.errors():
        loc = list(err.get("loc", ()))
        msg = err.get("msg", "Invalid value.")
        if loc[-1:] == ["dsn_env"] and err.get("type") == "string_pattern_mismatch":
            msg = _DSN_HINT
        errors.append({"loc": loc, "msg": msg, "type": err.get("type")})
    return JSONResponse(
        status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, content={"detail": errors}
    )


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        configure_logging(settings.log_level)
        upgrade_to_head(settings.app_db_url)
        engine = make_engine(settings.app_db_url)
        app.state.session_factory = make_session_factory(engine)
        yield
        engine.dispose()

    app = FastAPI(title="ETL Studio", lifespan=lifespan)
    app.state.settings = settings
    app.add_exception_handler(RequestValidationError, _validation_error)
    app.include_router(health.router)
    app.include_router(llm.router)
    app.include_router(connections.router)
    return app
