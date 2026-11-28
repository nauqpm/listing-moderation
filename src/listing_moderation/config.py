from pathlib import Path

from pydantic import Field, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

MAX_LISTING_TTL_SECONDS = 10 * 365 * 24 * 60 * 60  # 10 years


class Settings(BaseSettings):
    """Runtime settings loaded from environment variables."""

    model_config = SettingsConfigDict(
        env_prefix="",
        case_sensitive=False,
        extra="ignore",
    )

    database_url: str = Field(
        default="postgresql+psycopg://moderation:moderation@localhost:5432/moderation",
    )
    seed_dir: Path = Field(default=Path("seed"))
    alembic_ini_path: Path = Field(default=Path("alembic.ini"))
    db_connect_timeout_seconds: int = Field(default=3, ge=1, le=60)
    db_pool_size: int = Field(default=5, ge=1, le=100)
    db_max_overflow: int = Field(default=10, ge=0, le=100)
    db_pool_timeout_seconds: int = Field(default=5, ge=1, le=60)
    db_lock_timeout_ms: int = Field(default=2000, ge=100, le=30000)
    db_statement_timeout_ms: int = Field(default=5000, ge=100, le=60000)
    db_idle_in_transaction_timeout_ms: int = Field(default=15000, ge=1000, le=120000)
    readiness_statement_timeout_ms: int = Field(default=2000, ge=100, le=30000)
    worker_concurrency: int = Field(default=2, ge=1, le=32)
    worker_poll_interval_ms: int = Field(default=200, ge=10, le=60000)
    worker_contention_defer_min_ms: int = Field(default=100, ge=10, le=10000)
    worker_contention_defer_max_ms: int = Field(default=300, ge=10, le=10000)
    worker_failure_defer_ms: int = Field(default=1000, ge=50, le=60000)
    worker_error_backoff_ms: int = Field(default=1000, ge=50, le=60000)
    worker_max_error_backoff_ms: int = Field(default=30000, ge=100, le=300000)
    worker_shutdown_timeout_seconds: float = Field(default=15.0, ge=0.5, le=120.0)
    # Optional dynamic listing TTL in whole seconds (A12). Unset or empty disables expiry;
    # changes take effect on coordinated worker restart and apply to every published listing.
    listing_ttl_seconds: int | None = Field(default=None, ge=1, le=MAX_LISTING_TTL_SECONDS)
    log_level: str = Field(default="INFO")

    @field_validator("listing_ttl_seconds", mode="before")
    @classmethod
    def _validate_listing_ttl_seconds(cls, value: object) -> object:
        if value is None or value == "":
            return None
        if isinstance(value, (bool, float)):
            raise ValueError("listing_ttl_seconds must be a whole integer number of seconds.")
        if isinstance(value, str):
            if not value.isdigit() and not (value.startswith(("+", "-")) and value[1:].isdigit()):
                raise ValueError("listing_ttl_seconds must be a whole integer number of seconds.")
            return int(value)
        return value

    @model_validator(mode="after")
    def _validate_worker_bounds(self) -> "Settings":
        if self.worker_contention_defer_min_ms > self.worker_contention_defer_max_ms:
            raise ValueError(
                "worker_contention_defer_min_ms must be <= worker_contention_defer_max_ms."
            )
        if self.worker_error_backoff_ms > self.worker_max_error_backoff_ms:
            raise ValueError("worker_error_backoff_ms must be <= worker_max_error_backoff_ms.")
        return self


def load_settings() -> Settings:
    """Create a fresh Settings instance from the current environment."""
    return Settings()
