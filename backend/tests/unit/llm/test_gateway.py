"""LLM gateway: provider listing, explicit construction, no fallback, no import-time clients."""

import importlib.util
from typing import Any

import pytest
from langchain_groq import ChatGroq
from langchain_openai import AzureChatOpenAI

from etl_studio.config import Settings
from etl_studio.llm import gateway
from etl_studio.llm.gateway import (
    ProviderNotConfigured,
    get_chat_model,
    list_providers,
)

# Explicit kwargs beat any ETL_* variables on the machine running the tests.
_EMPTY: dict[str, Any] = {
    "azure_openai_endpoint": None,
    "azure_openai_api_key": None,
    "azure_openai_api_version": None,
    "azure_openai_deployment": None,
    "groq_api_key": None,
    "groq_model": None,
}


@pytest.fixture
def empty_settings() -> Settings:
    return Settings(_env_file=None, **_EMPTY)  # type: ignore[call-arg]


@pytest.fixture
def groq_settings() -> Settings:
    return Settings(  # type: ignore[call-arg]
        _env_file=None, **{**_EMPTY, "groq_api_key": "gsk_test", "groq_model": "llama-test"}
    )


@pytest.fixture
def azure_settings() -> Settings:
    return Settings(  # type: ignore[call-arg]
        _env_file=None,
        **{
            **_EMPTY,
            "azure_openai_endpoint": "https://example.openai.azure.com",
            "azure_openai_api_key": "az_test",
            "azure_openai_api_version": "2024-10-21",
            "azure_openai_deployment": "gpt-test",
        },
    )


def test_list_providers_reports_missing(empty_settings: Settings) -> None:
    info = {p.name: p for p in list_providers(empty_settings)}
    assert not info["groq"].configured and "ETL_GROQ_API_KEY" in info["groq"].missing
    assert info["azure_openai"].label == "Azure OpenAI"
    assert info["groq"].label == "Groq"
    assert info["azure_openai"].missing == [
        "ETL_AZURE_OPENAI_ENDPOINT",
        "ETL_AZURE_OPENAI_API_KEY",
        "ETL_AZURE_OPENAI_API_VERSION",
        "ETL_AZURE_OPENAI_DEPLOYMENT",
    ]


def test_list_providers_reports_configured(groq_settings: Settings) -> None:
    info = {p.name: p for p in list_providers(groq_settings)}
    assert info["groq"].configured and info["groq"].missing == []
    assert not info["azure_openai"].configured


def test_whitespace_setting_counts_as_missing(groq_settings: Settings) -> None:
    settings = groq_settings.model_copy(update={"groq_model": "   "})
    (groq,) = [p for p in list_providers(settings) if p.name == "groq"]
    assert groq.missing == ["ETL_GROQ_MODEL"]


def test_get_chat_model_unconfigured_names_missing(empty_settings: Settings) -> None:
    with pytest.raises(ProviderNotConfigured) as e:
        get_chat_model("groq", empty_settings)
    assert "ETL_GROQ_MODEL" in str(e.value)
    assert e.value.missing == ["ETL_GROQ_API_KEY", "ETL_GROQ_MODEL"]
    assert str(e.value) == "Groq isn't configured. Set ETL_GROQ_API_KEY, ETL_GROQ_MODEL."


def test_unconfigured_provider_does_not_fall_back(groq_settings: Settings) -> None:
    # Groq is configured, Azure is not: asking for Azure must fail, never hand back Groq.
    with pytest.raises(ProviderNotConfigured, match="Azure OpenAI isn't configured"):
        get_chat_model("azure_openai", groq_settings)


def test_unknown_provider_is_rejected(groq_settings: Settings) -> None:
    with pytest.raises(ValueError, match="Unknown LLM provider"):
        get_chat_model("openai", groq_settings)  # type: ignore[arg-type]


def test_get_chat_model_groq_applies_timeouts(groq_settings: Settings) -> None:
    m = get_chat_model("groq", groq_settings)
    # langchain-groq's validator turns temperature=0 into 1e-08 (Groq's API treats 0 specially).
    assert isinstance(m, ChatGroq) and m.temperature <= 1e-8 and m.max_retries == 2
    assert m.model_name == "llama-test" and m.request_timeout == 60.0


def test_get_chat_model_azure(azure_settings: Settings) -> None:
    m = get_chat_model("azure_openai", azure_settings)
    assert isinstance(m, AzureChatOpenAI)
    assert m.temperature == 0 and m.max_retries == 2 and m.request_timeout == 60.0
    assert m.deployment_name == "gpt-test"


def test_importing_gateway_creates_no_clients(monkeypatch: pytest.MonkeyPatch) -> None:
    def boom(*_: object, **__: object) -> None:
        raise AssertionError("client constructed at import time")

    monkeypatch.setattr(ChatGroq, "__init__", boom)
    monkeypatch.setattr(AzureChatOpenAI, "__init__", boom)
    # Execute a separate copy of the module: reload() would swap the classes other tests hold.
    spec = importlib.util.spec_from_file_location("gateway_copy", gateway.__file__)
    assert spec is not None and spec.loader is not None
    spec.loader.exec_module(importlib.util.module_from_spec(spec))
