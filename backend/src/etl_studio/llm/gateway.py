"""Build the chat model for the provider the user picked. No fallback between providers.

Clients are constructed only inside ``get_chat_model``; importing this module creates none.
"""

from dataclasses import dataclass
from typing import Literal, get_args

from langchain_core.language_models import BaseChatModel
from langchain_groq import ChatGroq
from langchain_openai import AzureChatOpenAI
from pydantic import SecretStr

from etl_studio.config import Settings

ProviderName = Literal["azure_openai", "groq"]

_LABELS: dict[ProviderName, str] = {"azure_openai": "Azure OpenAI", "groq": "Groq"}
_REQUIRED: dict[ProviderName, tuple[str, ...]] = {
    "azure_openai": (
        "azure_openai_endpoint",
        "azure_openai_api_key",
        "azure_openai_api_version",
        "azure_openai_deployment",
    ),
    "groq": ("groq_api_key", "groq_model"),
}


@dataclass
class ProviderInfo:
    name: ProviderName
    label: str
    configured: bool
    missing: list[str]


class ProviderNotConfigured(Exception):
    """The chosen provider lacks settings; ``missing`` lists the env var names to set."""

    def __init__(self, label: str, missing: list[str]) -> None:
        self.missing = missing
        super().__init__(f"{label} isn't configured. Set {', '.join(missing)}.")


def _missing(provider: ProviderName, settings: Settings) -> list[str]:
    out = []
    for field in _REQUIRED[provider]:
        value = getattr(settings, field)
        text = value.get_secret_value() if isinstance(value, SecretStr) else value
        if not (text and text.strip()):  # blank or whitespace is as good as unset
            out.append(f"ETL_{field.upper()}")
    return out


def list_providers(settings: Settings) -> list[ProviderInfo]:
    """Every supported provider, with what (if anything) is missing to use it."""
    infos = []
    for name in get_args(ProviderName):
        missing = _missing(name, settings)
        infos.append(ProviderInfo(name, _LABELS[name], not missing, missing))
    return infos


def get_chat_model(provider: ProviderName, settings: Settings) -> BaseChatModel:
    """The chat model for ``provider``. Raises ``ProviderNotConfigured``; never substitutes."""
    if provider not in _LABELS:
        raise ValueError(f"Unknown LLM provider {provider!r}. Choose azure_openai or groq.")
    missing = _missing(provider, settings)
    if missing:
        raise ProviderNotConfigured(_LABELS[provider], missing)
    if provider == "azure_openai":
        return AzureChatOpenAI(
            azure_endpoint=settings.azure_openai_endpoint,
            api_key=settings.azure_openai_api_key,
            api_version=settings.azure_openai_api_version,
            azure_deployment=settings.azure_openai_deployment,
            temperature=0,
            timeout=settings.llm_timeout_s,
            max_retries=settings.llm_max_retries,
        )
    return ChatGroq(
        model=str(settings.groq_model),  # non-blank: checked by _missing above
        api_key=settings.groq_api_key,
        temperature=0,
        timeout=settings.llm_timeout_s,
        max_retries=settings.llm_max_retries,
    )
