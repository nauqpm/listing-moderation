from contextlib import AbstractContextManager
from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from listing_moderation.domain.listings import ListingStatus, ListingView
from listing_moderation.domain.reference_data import SeedDataset


@dataclass(frozen=True, slots=True)
class BootstrapSummary:
    """Result summary produced after an atomic bootstrap seed upsert."""

    sellers_upserted: int
    categories_upserted: int
    banned_keywords_upserted: int
    seed_checksum: str


@dataclass(frozen=True, slots=True)
class AcceptedListing:
    """Minimal committed listing acknowledgement returned from persistence."""

    id: UUID
    status: ListingStatus


@dataclass(frozen=True, slots=True)
class IdempotencyLookupResult:
    """Outcome of a database-side idempotency lookup and JSONB equality check."""

    listing_id: UUID
    status: ListingStatus
    payload_matches: bool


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


class ListingSubmissionTransaction(Protocol):
    """Database operations executed within a caller-owned submission transaction."""

    def validate_jsonb_representability(self, raw_json: str) -> None:
        """Validate that raw_json is representable as a PostgreSQL JSONB object."""

    def find_idempotency_match(
        self,
        *,
        idempotency_key: str,
        raw_json: str,
    ) -> IdempotencyLookupResult | None:
        """Look up a committed idempotency key and compare payloads inside PostgreSQL."""

    def seller_exists(self, seller_id: str) -> bool:
        """Return True if seller_id exists in the sellers reference table."""

    def category_exists(self, category_id: str) -> bool:
        """Return True if category_id exists in the categories reference table."""

    def try_insert_pending_listing(
        self,
        *,
        listing_id: UUID,
        seller_id: str,
        category_id: str,
        title: str,
        description: str,
        price_vnd: int,
        idempotency_key: str | None,
        raw_json: str | None,
    ) -> AcceptedListing | None:
        """Attempt to insert a new pending listing; return None on idempotency_key conflict."""


class ListingSubmissionUnitOfWork(Protocol):
    """Transaction boundary factory for listing submission use cases."""

    def transaction(self) -> AbstractContextManager[ListingSubmissionTransaction]:
        """Open a READ COMMITTED transaction, committing on clean exit and rolling back on error."""


class ListingQueryStore(Protocol):
    """Outbound port for read-only listing detail and collection queries."""

    def get_by_id(self, listing_id: UUID) -> ListingView | None:
        """Fetch a single committed listing read projection by primary key."""

    def list_listings(
        self,
        *,
        seller_id: str | None = None,
        status: ListingStatus | None = None,
        limit: int = 20,
    ) -> list[ListingView]:
        """Fetch matching committed listing projections ordered by created_at DESC, id DESC."""
