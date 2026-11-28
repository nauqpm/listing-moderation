from dataclasses import dataclass
from typing import Protocol

from listing_moderation.domain.reference_data import SeedDataset


@dataclass(frozen=True, slots=True)
class BootstrapSummary:
    """Result summary produced after an atomic bootstrap seed upsert."""

    sellers_upserted: int
    categories_upserted: int
    banned_keywords_upserted: int
    seed_checksum: str


class SeedLoader(Protocol):
    """Outbound port for loading and validating reference seed data."""

    def load(self) -> SeedDataset:
        """Load, validate, and return all reference seed records."""


class ReferenceDataStore(Protocol):
    """Outbound port for atomically upserting reference data and recording bootstrap readiness."""

    def upsert_reference_data(self, dataset: SeedDataset) -> BootstrapSummary:
        """Atomically upsert reference records without deleting existing rows."""


class ReadinessChecker(Protocol):
    """Outbound port for verifying database availability and completed bootstrap state."""

    def is_ready(self) -> bool:
        """Return True only when the database is reachable and bootstrap has succeeded."""
