import json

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
