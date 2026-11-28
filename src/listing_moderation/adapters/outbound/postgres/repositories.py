import logging

from sqlalchemy import Engine, func, select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import SQLAlchemyError

from listing_moderation.adapters.outbound.postgres.schema import (
    banned_keywords_table,
    bootstrap_state_table,
    categories_table,
    sellers_table,
)
from listing_moderation.application.ports import BootstrapSummary
from listing_moderation.domain.reference_data import SeedDataset

logger = logging.getLogger(__name__)

_BOOTSTRAP_STATE_ID = 1
_BOOTSTRAP_READY_STATUS = "ready"


class PostgresReferenceDataStore:
    """Atomically upserts reference seed tables and records bootstrap completion."""

    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    def upsert_reference_data(self, dataset: SeedDataset) -> BootstrapSummary:
        seller_rows = [
            {
                "id": seller.id,
                "name": seller.name,
                "trust_score": seller.trust_score,
                "verified": seller.verified,
                "note": seller.note,
            }
            for seller in dataset.sellers
        ]
        category_rows = [
            {
                "id": category.id,
                "name": category.name,
                "median_price_vnd": category.median_price_vnd,
            }
            for category in dataset.categories
        ]
        keyword_rows = [
            {
                "normalized_term": keyword.normalized_term,
                "term": keyword.term,
            }
            for keyword in dataset.banned_keywords
        ]

        with self._engine.begin() as conn:
            seller_stmt = pg_insert(sellers_table).values(seller_rows)
            seller_stmt = seller_stmt.on_conflict_do_update(
                index_elements=[sellers_table.c.id],
                set_={
                    "name": seller_stmt.excluded.name,
                    "trust_score": seller_stmt.excluded.trust_score,
                    "verified": seller_stmt.excluded.verified,
                    "note": seller_stmt.excluded.note,
                    "updated_at": func.now(),
                },
            )
            conn.execute(seller_stmt)

            category_stmt = pg_insert(categories_table).values(category_rows)
            category_stmt = category_stmt.on_conflict_do_update(
                index_elements=[categories_table.c.id],
                set_={
                    "name": category_stmt.excluded.name,
                    "median_price_vnd": category_stmt.excluded.median_price_vnd,
                    "updated_at": func.now(),
                },
            )
            conn.execute(category_stmt)

            keyword_stmt = pg_insert(banned_keywords_table).values(keyword_rows)
            keyword_stmt = keyword_stmt.on_conflict_do_update(
                index_elements=[banned_keywords_table.c.normalized_term],
                set_={
                    "term": keyword_stmt.excluded.term,
                    "updated_at": func.now(),
                },
            )
            conn.execute(keyword_stmt)

            state_stmt = pg_insert(bootstrap_state_table).values(
                id=_BOOTSTRAP_STATE_ID,
                status=_BOOTSTRAP_READY_STATUS,
                seed_checksum=dataset.checksum,
                completed_at=func.now(),
            )
            state_stmt = state_stmt.on_conflict_do_update(
                index_elements=[bootstrap_state_table.c.id],
                set_={
                    "status": state_stmt.excluded.status,
                    "seed_checksum": state_stmt.excluded.seed_checksum,
                    "completed_at": func.now(),
                },
            )
            conn.execute(state_stmt)

        return BootstrapSummary(
            sellers_upserted=len(seller_rows),
            categories_upserted=len(category_rows),
            banned_keywords_upserted=len(keyword_rows),
            seed_checksum=dataset.checksum,
        )


class PostgresReadinessChecker:
    """Verifies database connectivity and successful bootstrap initialization."""

    def __init__(self, engine: Engine, *, statement_timeout_ms: int = 2000) -> None:
        self._engine = engine
        self._statement_timeout_ms = statement_timeout_ms

    def is_ready(self) -> bool:
        try:
            with self._engine.connect() as conn, conn.begin():
                conn.execute(
                    text("SELECT set_config('statement_timeout', :timeout_ms, true)"),
                    {"timeout_ms": str(self._statement_timeout_ms)},
                )
                status = conn.execute(
                    select(bootstrap_state_table.c.status).where(
                        bootstrap_state_table.c.id == _BOOTSTRAP_STATE_ID
                    )
                ).scalar_one_or_none()
                return status == _BOOTSTRAP_READY_STATUS
        except (SQLAlchemyError, OSError) as exc:
            logger.warning("Readiness check failed: %s", type(exc).__name__)
            return False
