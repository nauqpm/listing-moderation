from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy import Engine

from listing_moderation.adapters.inbound.http.errors import register_exception_handlers
from listing_moderation.adapters.inbound.http.routes import router as health_router
from listing_moderation.adapters.outbound.postgres.engine import create_db_engine
from listing_moderation.adapters.outbound.postgres.repositories import PostgresReadinessChecker
from listing_moderation.application.health import HealthService
from listing_moderation.config import Settings, load_settings


def create_app(
    settings: Settings | None = None,
    *,
    health_service: HealthService | None = None,
) -> FastAPI:
    """Build the FastAPI application with explicit dependency wiring."""
    engine: Engine | None = None
    if health_service is None:
        resolved = settings or load_settings()
        engine = create_db_engine(
            resolved.database_url,
            connect_timeout_seconds=resolved.db_connect_timeout_seconds,
        )
        readiness_checker = PostgresReadinessChecker(
            engine,
            statement_timeout_ms=resolved.readiness_statement_timeout_ms,
        )
        wired_health = HealthService(readiness_checker)
    else:
        wired_health = health_service

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            if engine is not None:
                engine.dispose()

    app = FastAPI(
        title="Listing Moderation Service",
        version="1.0.0",
        lifespan=lifespan,
    )
    app.state.health_service = wired_health
    register_exception_handlers(app)
    app.include_router(health_router)
    return app
