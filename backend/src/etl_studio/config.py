"""Application settings, read from ``ETL_*`` environment variables and an optional ``.env``."""

from functools import lru_cache

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Process-wide configuration. Secrets are ``SecretStr`` so they never show up in ``repr``."""

    # extra="ignore": .env also carries ETL_SQLSERVER_DSN, which is not a field (the app stores
    # only that variable's name). env_ignore_empty: a copied .env.example with blank values
    # falls back to defaults instead of failing validation or yielding "" for optional fields.
    model_config = SettingsConfigDict(
        env_prefix="ETL_", env_file=".env", extra="ignore", env_ignore_empty=True
    )

    app_db_url: str = "sqlite:///./data/app.db"
    acting_user: str = "local-user"
    log_level: str = "INFO"

    azure_openai_endpoint: str | None = None
    azure_openai_api_key: SecretStr | None = None
    azure_openai_api_version: str | None = None
    azure_openai_deployment: str | None = None

    groq_api_key: SecretStr | None = None
    groq_model: str | None = None

    llm_timeout_s: float = 60.0
    llm_max_retries: int = 2


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return the cached ``Settings`` instance (call ``get_settings.cache_clear()`` in tests)."""
    return Settings()
