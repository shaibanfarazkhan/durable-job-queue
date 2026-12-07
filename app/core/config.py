"""Environment-backed application settings."""

from functools import lru_cache
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Settings loaded from environment variables and an optional .env file."""

    app_name: str = "Durable Job Queue"
    environment: Literal["development", "testing", "production"] = "development"
    log_level: str = "INFO"
    max_attempts: int = Field(default=3, ge=1)
    database_url: str = (
        "postgresql+asyncpg://durable_job_queue:durable_job_queue"
        "@localhost:5432/durable_job_queue"
    )

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    """Return a cached settings instance."""
    return Settings()
