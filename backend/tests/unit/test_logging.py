import json
import time

import pytest
import structlog

from etl_studio.logging import configure_logging, redact_secrets, redact_text


def test_redacts_secret_keys() -> None:
    out = redact_secrets(
        None, "info", {"event": "x", "dsn": "Server=a;PWD=p1", "api_key": "k", "rows": 3}
    )
    assert out["dsn"] == "***" and out["api_key"] == "***" and out["rows"] == 3


def test_redacts_password_patterns_inside_text() -> None:
    out = redact_secrets(None, "error", {"event": "connect failed: Server=a;UID=u;PWD=hunter2;"})
    assert "hunter2" not in out["event"] and "PWD=***" in out["event"]


def test_redact_text_masks_pwd_and_password() -> None:
    assert redact_text("a;Password=s3cret;b;pwd=x") == "a;Password=***;b;pwd=***"


def test_configure_logging_emits_redacted_json(capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging("INFO")
    log = structlog.get_logger()
    log.debug("hidden")
    try:
        raise RuntimeError("bad Server=a;PWD=hunter2;")
    except RuntimeError:
        log.error("boom", api_key="k", exc_info=True)
    lines = capsys.readouterr().out.splitlines()
    assert len(lines) == 1  # debug filtered at INFO
    record = json.loads(lines[0])
    assert record["event"] == "boom" and record["level"] == "error" and record["api_key"] == "***"
    assert "hunter2" not in lines[0] and "PWD=***" in record["exception"]


def test_configure_logging_rejects_unknown_level() -> None:
    with pytest.raises(ValueError, match="Unknown log level"):
        configure_logging("LOUD")


def test_redacts_exception_values() -> None:
    out = redact_secrets(
        None, "error", {"event": "x", "error": RuntimeError("Server=a;PWD=hunter2;")}
    )
    assert "hunter2" not in str(out["error"]) and "PWD=***" in str(out["error"])


def test_redacts_inside_lists_and_tuples() -> None:
    out = redact_secrets(
        None,
        "error",
        {"event": "x", "parts": ["Server=a;PWD=hunter2;"], "pair": ("a", {"pwd": "p"}, "PWD=zz")},
    )
    assert out["parts"] == ["Server=a;PWD=***;"]
    assert out["pair"] == ["a", {"pwd": "***"}, "PWD=***"]


@pytest.mark.parametrize(
    "key", ["api_key", "API_KEY", "apikey", "access_token", "token", "key", "Password", "dsn",
            "client_secret", "db_pwd", "credentials", "private_key", "access_key"],
)  # fmt: skip
def test_masks_secret_key_names(key: str) -> None:
    assert redact_secrets(None, "info", {"event": "x", key: "v"})[key] == "***"


@pytest.mark.parametrize("key", ["prompt_tokens", "max_tokens", "primary_key", "rows", "monkey"])
def test_does_not_mask_benign_key_names(key: str) -> None:
    assert redact_secrets(None, "info", {"event": "x", key: 7})[key] == 7


def test_redact_text_is_brace_and_space_aware() -> None:
    braced = redact_text("Server=a;PWD={ab;cd};UID=u")
    assert "ab" not in braced and "cd" not in braced and braced == "Server=a;PWD=***;UID=u"
    escaped = redact_text("PWD={ab}}cd};UID=u")  # ODBC escapes "}" as "}}"
    assert "ab" not in escaped and "cd" not in escaped and escaped == "PWD=***;UID=u"
    assert redact_text("PWD = x;UID=u") == "PWD=***;UID=u"


def test_redact_text_masks_url_credentials() -> None:
    out = redact_text("could not connect to postgresql://etl:s3cret@db.example.com:5432/app")
    assert "s3cret" not in out
    assert "postgresql://etl:***@db.example.com:5432/app" in out
    # No password present: left alone.
    assert redact_text("postgresql://etl@host/db") == "postgresql://etl@host/db"
    # Empty user part (e.g. Redis): the password must still be masked.
    assert redact_text("redis://:s3cret@host:6379/0") == "redis://:***@host:6379/0"


def test_redact_text_cost_is_bounded_on_unclosed_braces() -> None:
    # Many unclosed "PWD={" must not trigger regex backtracking blow-up (synchronous on every log).
    n = 3000  # ~21KB
    start = time.perf_counter()
    out = redact_text("PWD={a;" * n)
    elapsed = time.perf_counter() - start
    assert elapsed < 1.0, f"redact_text took {elapsed:.2f}s on {n * 7} chars"
    assert out == "PWD=***;" * n  # nothing of the secret survives
