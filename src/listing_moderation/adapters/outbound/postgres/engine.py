from sqlalchemy import Engine, create_engine


def create_db_engine(
    database_url: str,
    *,
    connect_timeout_seconds: int = 3,
    pool_size: int = 5,
    max_overflow: int = 10,
    pool_timeout_seconds: int = 5,
    lock_timeout_ms: int = 2000,
    statement_timeout_ms: int = 5000,
    idle_in_transaction_timeout_ms: int = 15000,
) -> Engine:
    """Create a synchronous SQLAlchemy Core engine backed by psycopg 3."""
    pg_options = (
        f"-c lock_timeout={lock_timeout_ms} "
        f"-c statement_timeout={statement_timeout_ms} "
        f"-c idle_in_transaction_session_timeout={idle_in_transaction_timeout_ms}"
    )
    return create_engine(
        database_url,
        isolation_level="READ COMMITTED",
        pool_pre_ping=True,
        pool_size=pool_size,
        max_overflow=max_overflow,
        pool_timeout=pool_timeout_seconds,
        hide_parameters=True,
        connect_args={
            "connect_timeout": connect_timeout_seconds,
            "options": pg_options,
        },
    )
