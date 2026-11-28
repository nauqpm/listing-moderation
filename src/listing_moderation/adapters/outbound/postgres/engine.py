from sqlalchemy import Engine, create_engine


def create_db_engine(
    database_url: str,
    *,
    connect_timeout_seconds: int = 3,
) -> Engine:
    """Create a synchronous SQLAlchemy Core engine backed by psycopg 3."""
    return create_engine(
        database_url,
        pool_pre_ping=True,
        connect_args={"connect_timeout": connect_timeout_seconds},
    )
