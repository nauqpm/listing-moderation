import logging
import sys

from listing_moderation.adapters.outbound.filesystem.seed_loader import FilesystemSeedLoader
from listing_moderation.adapters.outbound.postgres.engine import create_db_engine
from listing_moderation.adapters.outbound.postgres.migrations import run_migrations
from listing_moderation.adapters.outbound.postgres.repositories import PostgresReferenceDataStore
from listing_moderation.application.bootstrap import BootstrapService
from listing_moderation.application.ports import BootstrapSummary
from listing_moderation.config import Settings, load_settings

logger = logging.getLogger(__name__)


def run_bootstrap(settings: Settings | None = None) -> BootstrapSummary:
    """Execute one-shot database migration and atomic reference seed initialization."""
    resolved = settings or load_settings()
    engine = create_db_engine(
        resolved.database_url,
        connect_timeout_seconds=resolved.db_connect_timeout_seconds,
    )
    try:
        service = BootstrapService(
            seed_loader=FilesystemSeedLoader(resolved.seed_dir),
            store=PostgresReferenceDataStore(engine),
            migrate=lambda: run_migrations(resolved.database_url, resolved.alembic_ini_path),
        )
        return service.run()
    finally:
        engine.dispose()


def main() -> int:
    settings = load_settings()
    logging.basicConfig(
        level=getattr(logging, settings.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )
    try:
        summary = run_bootstrap(settings)
    except Exception as exc:
        logger.error("Bootstrap failed: %s", exc)
        return 1

    logger.info(
        "Bootstrap succeeded: sellers=%d categories=%d banned_keywords=%d checksum=%s",
        summary.sellers_upserted,
        summary.categories_upserted,
        summary.banned_keywords_upserted,
        summary.seed_checksum[:12],
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
