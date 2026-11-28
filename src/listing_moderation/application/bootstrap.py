from collections.abc import Callable

from listing_moderation.application.ports import (
    BootstrapSummary,
    ReferenceDataStore,
    SeedLoader,
)


class BootstrapService:
    """Coordinates reference seed validation, schema migration, and atomic upsert."""

    def __init__(
        self,
        seed_loader: SeedLoader,
        store: ReferenceDataStore,
        *,
        migrate: Callable[[], None] | None = None,
    ) -> None:
        self._seed_loader = seed_loader
        self._store = store
        self._migrate = migrate

    def run(self) -> BootstrapSummary:
        """Validate all seed files before migrating schema and atomically upserting data."""
        dataset = self._seed_loader.load()
        if self._migrate is not None:
            self._migrate()
        return self._store.upsert_reference_data(dataset)
