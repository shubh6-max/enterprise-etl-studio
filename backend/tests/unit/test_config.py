from pathlib import Path

import pytest

from etl_studio.config import Settings


def test_settings_read_prefixed_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("ETL_GROQ_MODEL", "some-model")
    monkeypatch.setenv("ETL_GROQ_API_KEY", "gsk_test")
    s = Settings(_env_file=None)  # env vars only; a developer's local .env must not interfere
    assert s.groq_model == "some-model"
    assert s.groq_api_key is not None and s.groq_api_key.get_secret_value() == "gsk_test"
    assert "gsk_test" not in repr(s)


def test_settings_defaults(monkeypatch: pytest.MonkeyPatch) -> None:
    # Clear any ambient ETL_* vars so the defaults are what is asserted.
    for name in ("ETL_LLM_TIMEOUT_S", "ETL_LLM_MAX_RETRIES", "ETL_ACTING_USER"):
        monkeypatch.delenv(name, raising=False)
    s = Settings(_env_file=None)
    assert s.llm_timeout_s == 60.0 and s.llm_max_retries == 2 and s.acting_user == "local-user"


def test_env_example_loads_cleanly(monkeypatch: pytest.MonkeyPatch) -> None:
    # A copied .env.example (blank values, extra ETL_SQLSERVER_DSN) must not break Settings.
    for name in ("ETL_GROQ_API_KEY", "ETL_GROQ_MODEL", "ETL_LLM_TIMEOUT_S", "ETL_LLM_MAX_RETRIES"):
        monkeypatch.delenv(name, raising=False)
    s = Settings(_env_file=Path(__file__).parents[3] / ".env.example")
    assert s.groq_api_key is None and s.groq_model is None
    assert s.llm_timeout_s == 60.0 and s.llm_max_retries == 2
