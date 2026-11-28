from pathlib import Path

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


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
    log_level: str = Field(default="INFO")


def load_settings() -> Settings:
    """Create a fresh Settings instance from the current environment."""
    return Settings()
