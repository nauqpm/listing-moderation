from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy import Engine

from listing_moderation.adapters.inbound.http.errors import register_exception_handlers
from listing_moderation.adapters.inbound.http.listing_routes import router as listings_router
from listing_moderation.adapters.inbound.http.routes import router as health_router
from listing_moderation.adapters.outbound.postgres.engine import create_db_engine
from listing_moderation.adapters.outbound.postgres.listings import (
    PostgresListingQueryStore,
    PostgresListingSubmissionUnitOfWork,
)
from listing_moderation.adapters.outbound.postgres.moderation import (
    PostgresHumanModerationUnitOfWork,
)
from listing_moderation.adapters.outbound.postgres.repositories import PostgresReadinessChecker
from listing_moderation.application.health import HealthService
from listing_moderation.application.moderation import HumanModerationService
from listing_moderation.application.queries import ListingQueryService
from listing_moderation.application.submissions import ListingSubmissionService
from listing_moderation.config import Settings, load_settings


def create_app(
    settings: Settings | None = None,
    *,
    health_service: HealthService | None = None,
    submission_service: ListingSubmissionService | None = None,
    query_service: ListingQueryService | None = None,
    human_decision_service: HumanModerationService | None = None,
) -> FastAPI:
    """Build the FastAPI application with explicit dependency wiring."""
    engine: Engine | None = None
    if health_service is None:
        resolved = settings or load_settings()
        engine = create_db_engine(
            resolved.database_url,
            connect_timeout_seconds=resolved.db_connect_timeout_seconds,
            pool_size=resolved.db_pool_size,
            max_overflow=resolved.db_max_overflow,
            pool_timeout_seconds=resolved.db_pool_timeout_seconds,
            lock_timeout_ms=resolved.db_lock_timeout_ms,
            statement_timeout_ms=resolved.db_statement_timeout_ms,
            idle_in_transaction_timeout_ms=resolved.db_idle_in_transaction_timeout_ms,
        )
        readiness_checker = PostgresReadinessChecker(
            engine,
            statement_timeout_ms=resolved.readiness_statement_timeout_ms,
        )
        wired_health = HealthService(readiness_checker)
    else:
        wired_health = health_service

    if submission_service is not None:
        wired_submission: ListingSubmissionService | None = submission_service
    elif engine is not None:
        wired_submission = ListingSubmissionService(
            PostgresListingSubmissionUnitOfWork(engine)
        )
    else:
        wired_submission = None

    if query_service is not None:
        wired_query: ListingQueryService | None = query_service
    elif engine is not None:
        wired_query = ListingQueryService(PostgresListingQueryStore(engine))
    else:
        wired_query = None

    if human_decision_service is not None:
        wired_human_decision: HumanModerationService | None = human_decision_service
    elif engine is not None:
        wired_human_decision = HumanModerationService(PostgresHumanModerationUnitOfWork(engine))
    else:
        wired_human_decision = None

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
    app.state.submission_service = wired_submission
    app.state.query_service = wired_query
    app.state.human_decision_service = wired_human_decision
    register_exception_handlers(app)
    app.include_router(health_router)
    app.include_router(listings_router)
    return app
