"""Environment-backed application settings."""

from functools import lru_cache
from typing import Literal

from pydantic import Field, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Settings loaded from environment variables and an optional .env file."""

    app_name: str = "Durable Job Queue"
    environment: Literal["development", "testing", "production"] = "development"
    log_level: Literal["CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"] = "INFO"
    max_attempts: int = Field(default=3, ge=1)
    retry_base_delay_seconds: float = Field(default=1.0, ge=0)
    worker_poll_interval_seconds: float = Field(default=1.0, gt=0)
    worker_heartbeat_interval_seconds: float = Field(default=10.0, gt=0)
    worker_timeout_seconds: float = Field(default=60.0, gt=0)
    worker_handler_module: str | None = None
    database_url: str = (
        "postgresql+asyncpg://durable_job_queue:durable_job_queue"
        "@localhost:5432/durable_job_queue"
    )

    @model_validator(mode="after")
    def validate_worker_intervals(self) -> "Settings":
        """Keep heartbeat frequency safely below the lease expiry timeout."""
        if self.worker_heartbeat_interval_seconds >= self.worker_timeout_seconds:
            raise ValueError(
                "worker_heartbeat_interval_seconds must be below worker_timeout_seconds"
            )
        return self

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )


@lru_cache
def get_settings() -> Settings:
    """Return a cached settings instance."""
    return Settings()
