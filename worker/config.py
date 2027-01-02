from functools import lru_cache

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: SecretStr
    rabbitmq_url: SecretStr

    s3_endpoint: str
    s3_access_key: SecretStr
    s3_secret_key: SecretStr
    s3_bucket: str = "doclens"

    anthropic_api_key: SecretStr
    # Set this to use a stand-in for the Claude API during local development.
    anthropic_base_url: str | None = None
    vlm_model: str = "claude-sonnet-5-5"
    vlm_timeout_seconds: float = 120
    vlm_max_tokens: int = 8192

    max_attempts: int = 3


@lru_cache
def get_settings() -> Settings:
    return Settings()
