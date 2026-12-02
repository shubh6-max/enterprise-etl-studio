"""Structured JSON logging with secret redaction."""

import logging
import re
from collections.abc import Mapping
from typing import Any

import structlog
from structlog.typing import EventDict

# Event-dict key names whose values are masked outright (compared case-insensitively). Substring
# parts are specific on purpose: a bare "key"/"token" would also mask prompt_tokens, primary_key.
_SECRET_KEY_PARTS = (
    "password",
    "pwd",
    "secret",
    "dsn",
    "credential",
    "apikey",
    "api_key",
    "access_key",
    "private_key",
)
# Credentials embedded in free text, e.g. an ODBC connection string in an error message.
# ODBC allows PWD={a;b} (with "}}" as an escaped "}"), and spaces around "=". Possessive
# quantifiers (Python 3.11+) keep unclosed "{" from causing quadratic backtracking.
_PWD_PATTERN = re.compile(r"(?i)(pwd|password)\s*=\s*(\{(?:[^}]++|\}\})*+\}|[^;]*)")
# URL userinfo, e.g. postgresql://user:pass@host/db or redis://:pass@host (empty user allowed;
# password may not contain "@" or "/").
_URL_CRED_PATTERN = re.compile(r"(://[^/\s:@]*:)[^@\s/]+@")
_MASK = "***"


def redact_text(s: str) -> str:
    """Mask ``PWD=`` / ``Password=`` values and ``://user:pass@`` URL credentials in free text."""
    s = _PWD_PATTERN.sub(r"\1=" + _MASK, s)
    return _URL_CRED_PATTERN.sub(r"\1" + _MASK + "@", s)


def _is_secret_key(key: Any) -> bool:
    name = str(key).lower()
    return name == "key" or name.endswith("token") or any(p in name for p in _SECRET_KEY_PARTS)


def _redact_value(value: Any) -> Any:
    if isinstance(value, str):
        return redact_text(value)
    if isinstance(value, BaseException):
        # Rendered via str()/repr() downstream, so scrub that text now.
        return redact_text(repr(value))
    if isinstance(value, dict):
        return _redact_mapping(value)
    if isinstance(value, list | tuple):
        return [_redact_value(v) for v in value]
    return value


def _redact_mapping(d: Mapping[Any, Any]) -> dict[Any, Any]:
    return {k: _MASK if _is_secret_key(k) else _redact_value(v) for k, v in d.items()}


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
