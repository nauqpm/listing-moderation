import os
from logging.config import fileConfig

from alembic import context
from sqlalchemy import create_engine, pool

from listing_moderation.adapters.outbound.postgres.schema import metadata

config = context.config

if config.config_file_name is not None and config.attributes.get("configure_logger", True):
    fileConfig(config.config_file_name)

target_metadata = metadata


def _resolve_database_url() -> str:
    url = config.attributes.get("database_url")
    if isinstance(url, str) and url:
        return url
    env_url = os.environ.get("DATABASE_URL")
    if env_url:
        return env_url
    main_url = config.get_main_option("sqlalchemy.url")
    if not main_url:
        raise RuntimeError("No database URL configured for Alembic.")
    return main_url


def run_migrations_offline() -> None:
    """Run migrations in offline mode."""
    context.configure(
        url=_resolve_database_url(),
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Run migrations in online mode using synchronous psycopg 3."""
    connectable = create_engine(
        _resolve_database_url(),
        poolclass=pool.NullPool,
    )
    with connectable.connect() as connection:
        context.configure(connection=connection, target_metadata=target_metadata)
        with context.begin_transaction():
            context.run_migrations()
    connectable.dispose()


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
