import os
from collections.abc import Iterator
from pathlib import Path

import pytest
from sqlalchemy import Engine, text

from listing_moderation.adapters.outbound.postgres.engine import create_db_engine

REPO_ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture(scope="session")
def repo_root() -> Path:
    return REPO_ROOT


@pytest.fixture(scope="session")
def seed_dir(repo_root: Path) -> Path:
    return repo_root / "seed"


@pytest.fixture(scope="session")
def alembic_ini_path(repo_root: Path) -> Path:
    return repo_root / "alembic.ini"


@pytest.fixture(scope="session")
def database_url() -> str:
    url = os.environ.get("DATABASE_URL")
    if not url:
        pytest.skip("DATABASE_URL is not set; skipping PostgreSQL integration tests.")
    return url


@pytest.fixture
def clean_db_engine(database_url: str) -> Iterator[Engine]:
    """Reset the public schema so every integration test starts from an empty PostgreSQL DB."""
    engine = create_db_engine(database_url, connect_timeout_seconds=5)
    with engine.begin() as conn:
        conn.execute(text("DROP SCHEMA IF EXISTS public CASCADE"))
        conn.execute(text("CREATE SCHEMA public"))
    try:
        yield engine
    finally:
        engine.dispose()
