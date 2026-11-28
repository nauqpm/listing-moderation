from pathlib import Path

from alembic import command
from alembic.config import Config


def run_migrations(database_url: str, alembic_ini_path: Path) -> None:
    """Upgrade the target PostgreSQL database to Alembic head."""
    if not alembic_ini_path.is_file():
        raise FileNotFoundError(f"Alembic config file not found: {alembic_ini_path}")

    cfg = Config(str(alembic_ini_path))
    cfg.attributes["database_url"] = database_url
    cfg.attributes["configure_logger"] = False
    cfg.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))
    command.upgrade(cfg, "head")
