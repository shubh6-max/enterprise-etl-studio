"""Structured JSON logging with secret redaction."""

import logging
import re
from collections.abc import Mapping
from typing import Any

import structlog
from structlog.typing import EventDict

# Event-dict keys whose values are masked outright (case-insensitive substring match).
_SECRET_KEY_PARTS = ("password", "pwd", "secret", "key", "token", "dsn")
# Credentials embedded in free text, e.g. an ODBC connection string in an error message.
_TEXT_PATTERN = re.compile(r"(?i)(pwd|password)=[^;]*")
_MASK = "***"


def redact_text(s: str) -> str:
    """Mask ``PWD=`` / ``Password=`` values inside free text, keeping the key name."""
    return _TEXT_PATTERN.sub(r"\1=" + _MASK, s)


def _redact_value(value: Any) -> Any:
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, dict):
        return _redact_mapping(value)
    return value


def _redact_mapping(d: Mapping[Any, Any]) -> dict[Any, Any]:
    return {
        k: _MASK if any(p in str(k).lower() for p in _SECRET_KEY_PARTS) else _redact_value(v)
        for k, v in d.items()
    }


def redact_secrets(_: Any, __: str, event_dict: EventDict) -> dict[str, Any]:
    """structlog processor: mask secret-named keys and password patterns in string values."""
    return _redact_mapping(event_dict)


def configure_logging(level: str) -> None:
    """Configure structlog for JSON output at ``level`` (e.g. ``"INFO"``)."""
    levels = logging.getLevelNamesMapping()
    level_no = levels.get(level.upper())
    if level_no is None:
        raise ValueError(f"Unknown log level {level!r}; expected one of {sorted(levels)}")
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            # Render exception text first so redact_secrets also scrubs it.
            structlog.processors.format_exc_info,
            redact_secrets,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(level_no),
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=False,
    )
