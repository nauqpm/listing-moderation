from contextlib import AbstractContextManager
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol
from uuid import UUID

from listing_moderation.domain.listings import (
    AutomatedOutcome,
    DuplicateIdentity,
    HumanOutcome,
    ListingStatus,
    ListingView,
)
from listing_moderation.domain.moderation import DuplicateCheckResult, ModerationListingInput
from listing_moderation.domain.reference_data import BannedKeyword, Category, SeedDataset, Seller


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


@dataclass(frozen=True, slots=True)
class ClaimedPendingListing:
    """Minimal listing work-item snapshot claimed for automated moderation."""

    listing: ModerationListingInput
    retry_generation: int
    failure_count: int = 0
    next_attempt_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class PersistedAutomatedDecision:
    """Committed automated moderation transition returned by a guarded UPDATE."""

    listing_id: UUID
    status: ListingStatus
    outcome: AutomatedOutcome
    decided_at: datetime


@dataclass(frozen=True, slots=True)
class ClaimedAutoApprovedListing:
    """Minimal listing work-item snapshot claimed for automated publication."""

    listing_id: UUID
    retry_generation: int
    failure_count: int = 0
    next_attempt_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class PersistedPublication:
    """Committed automated publication transition returned by a guarded UPDATE."""

    listing_id: UUID
    status: ListingStatus
    published_at: datetime


@dataclass(frozen=True, slots=True)
class ClaimedExpirableListing:
    """Minimal published listing snapshot claimed for TTL expiry."""

    listing_id: UUID
    seller_id: str
    retry_generation: int
    failure_count: int = 0
    next_attempt_at: datetime | None = None


class AutomatedModerationTransaction(Protocol):
    """Database operations executed within a single READ COMMITTED worker transaction."""

    def claim_next_pending_listing(self) -> ClaimedPendingListing | None:
        """Claim the oldest eligible pending listing using FOR UPDATE SKIP LOCKED."""

    def load_banned_keywords(self) -> tuple[BannedKeyword, ...]:
        """Load current banned keywords from persistence."""

    def lock_and_load_seller(self, seller_id: str) -> Seller:
        """Lock the seller row with FOR NO KEY UPDATE NOWAIT and return its reference facts."""

    def load_category(self, category_id: str) -> Category:
        """Load the category reference record required for moderation rules."""

    def find_active_duplicates(
        self,
        *,
        exclude_listing_id: UUID,
        identity: DuplicateIdentity,
    ) -> DuplicateCheckResult:
        """Run a fresh non-locking SELECT for active duplicates matching identity."""

    def persist_automated_decision(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        target_status: ListingStatus,
        outcome: AutomatedOutcome,
        reasons: list[dict[str, Any]],
    ) -> PersistedAutomatedDecision | None:
        """Atomically persist the automated moderation result if guards still hold."""

    def claim_auto_approved_listing_by_id(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int | None = None,
    ) -> ClaimedAutoApprovedListing | None:
        """Lock a specific eligible auto_approved listing row using FOR UPDATE SKIP LOCKED."""

    def claim_next_auto_approved_listing(self) -> ClaimedAutoApprovedListing | None:
        """Claim the oldest eligible auto_approved listing using FOR UPDATE SKIP LOCKED."""

    def persist_publication(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
    ) -> PersistedPublication | None:
        """Atomically transition an eligible auto_approved listing to published."""

    def claim_next_expirable_listing(self, *, ttl_seconds: int) -> ClaimedExpirableListing | None:
        """Claim the oldest published listing past its TTL using FOR UPDATE SKIP LOCKED."""

    def lock_seller(self, seller_id: str) -> None:
        """Lock the seller row with FOR NO KEY UPDATE NOWAIT without loading moderation facts."""

    def persist_expiry(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        ttl_seconds: int,
    ) -> datetime | None:
        """Guarded published -> expired transition; return expired_at or None if stale."""


class AutomatedModerationUnitOfWork(Protocol):
    """Transaction boundary factory for automated moderation, publication, and deferral."""

    def transaction(self) -> AbstractContextManager[AutomatedModerationTransaction]:
        """Open a READ COMMITTED transaction, committing on clean exit and rolling back on error."""

    def record_item_failure(
        self,
        *,
        listing_id: UUID,
        phase: ListingStatus,
        expected_retry_generation: int,
        expected_failure_count: int,
        expected_next_attempt_at: datetime | None,
        ttl_seconds: int | None = None,
    ) -> bool:
        """After rollback, atomically charge a confirmed fact failure to the observed attempt."""

    def defer_pending_listing(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        defer_ms: int,
        expected_failure_count: int,
        expected_next_attempt_at: datetime | None,
    ) -> bool:
        """Defer next_attempt_at for a pending listing in a separate guarded transaction."""

    def defer_auto_approved_listing(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        defer_ms: int,
        expected_failure_count: int,
        expected_next_attempt_at: datetime | None,
    ) -> bool:
        """Defer next_attempt_at for an auto_approved listing in a separate guarded transaction."""

    def defer_published_listing(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        defer_ms: int,
        ttl_seconds: int,
        expected_failure_count: int,
        expected_next_attempt_at: datetime | None,
    ) -> bool:
        """Defer next_attempt_at for a TTL-eligible published listing in a guarded transaction."""


@dataclass(frozen=True, slots=True)
class LockedListingForHumanDecision:
    """Locked listing snapshot inspected inside a human-resolution transaction."""

    listing: ModerationListingInput
    status: ListingStatus
    automated_outcome: AutomatedOutcome | None
    has_automated_reasons: bool
    has_automated_decided_at: bool
    has_human_decision: bool
    has_lifecycle_timestamps: bool

    @property
    def is_eligible_for_human_decision(self) -> bool:
        """Return True iff the locked listing is awaiting human resolution with valid escalation."""
        return (
            self.status is ListingStatus.NEEDS_HUMAN
            and self.automated_outcome is AutomatedOutcome.ESCALATED
            and self.has_automated_reasons
            and self.has_automated_decided_at
            and not self.has_human_decision
            and not self.has_lifecycle_timestamps
        )


class HumanModerationTransaction(Protocol):
    """Database operations executed within a single READ COMMITTED human-resolution transaction."""

    def lock_listing_for_human_decision(
        self,
        listing_id: UUID,
    ) -> LockedListingForHumanDecision | None:
        """Lock the target listing by ID with FOR UPDATE (without SKIP LOCKED)."""

    def lock_seller_for_approval(self, seller_id: str) -> None:
        """Acquire a bounded blocking FOR NO KEY UPDATE lock on the seller row."""

    def find_active_duplicates(
        self,
        *,
        exclude_listing_id: UUID,
        identity: DuplicateIdentity,
    ) -> DuplicateCheckResult:
        """Run a fresh non-locking SELECT for active duplicates matching identity."""

    def persist_human_decision(
        self,
        *,
        listing_id: UUID,
        outcome: HumanOutcome,
        reasons: list[dict[str, Any]],
    ) -> ListingView | None:
        """Atomically persist the human decision (and publication on approval) if guards hold."""


class HumanModerationUnitOfWork(Protocol):
    """Transaction boundary factory for human moderation resolution use cases."""

    def transaction(self) -> AbstractContextManager[HumanModerationTransaction]:
        """Open a READ COMMITTED transaction, committing on clean exit and rolling back on error."""
