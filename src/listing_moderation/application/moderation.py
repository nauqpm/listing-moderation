from __future__ import annotations

import logging
import random
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from listing_moderation.application.errors import (
    ApplicationError,
    DatabaseInternalError,
    DatabaseUnavailableError,
)
from listing_moderation.application.ports import (
    AutomatedModerationTransaction,
    AutomatedModerationUnitOfWork,
    ClaimedAutoApprovedListing,
    ClaimedExpirableListing,
    ClaimedPendingListing,
    HumanModerationUnitOfWork,
)
from listing_moderation.domain.listings import (
    AutomatedOutcome,
    HumanOutcome,
    ListingStatus,
    ListingView,
)
from listing_moderation.domain.moderation import (
    ModerationFactError,
    build_human_decision_reason,
    evaluate_post_r1_moderation,
    evaluate_pre_duplicate_moderation,
    evaluate_r3_duplicate,
)

logger = logging.getLogger(__name__)

_OUTCOME_TO_STATUS: dict[AutomatedOutcome, ListingStatus] = {
    AutomatedOutcome.APPROVED: ListingStatus.AUTO_APPROVED,
    AutomatedOutcome.REJECTED: ListingStatus.AUTO_REJECTED,
    AutomatedOutcome.ESCALATED: ListingStatus.NEEDS_HUMAN,
}


class SellerLockContentionError(ApplicationError):
    """Raised when a seller row lock (FOR NO KEY UPDATE NOWAIT) is already held."""


class HumanModerationError(ApplicationError):
    """Base application error for human moderation resolution failures."""


class ListingNotFoundForDecisionError(HumanModerationError):
    """Raised when the target listing for a human decision does not exist."""


class InvalidListingStatusError(HumanModerationError):
    """Raised when the target listing is not eligible for human moderation resolution."""


class DuplicateActiveListingError(HumanModerationError):
    """Raised when human approval conflicts with an existing active duplicate listing."""


class ModerationPassStatus(StrEnum):
    """Outcome of a single automated moderation worker pass."""

    IDLE = "idle"
    PROCESSED = "processed"
    STALE_WRITE = "stale_write"
    DEFERRED_CONTENTION = "deferred_contention"
    DEFERRED_FAILURE = "deferred_failure"


@dataclass(frozen=True, slots=True)
class ModerationPassResult:
    """Structured result of one worker pass over a pending (or, for expiry, published) listing."""

    status: ModerationPassStatus
    listing_id: UUID | None = None
    listing_status: ListingStatus | None = None
    outcome: AutomatedOutcome | None = None
    defer_ms: int | None = None


class PublicationPassStatus(StrEnum):
    """Outcome of a single automated publication or recovery pass."""

    IDLE = "idle"
    PUBLISHED = "published"
    NOT_ELIGIBLE = "not_eligible"
    STALE_WRITE = "stale_write"
    DEFERRED_FAILURE = "deferred_failure"


@dataclass(frozen=True, slots=True)
class PublicationPassResult:
    """Structured result of attempting to publish one eligible auto_approved listing."""

    status: PublicationPassStatus
    listing_id: UUID | None = None
    published_at: datetime | None = None
    defer_ms: int | None = None


def outcome_to_listing_status(outcome: AutomatedOutcome) -> ListingStatus:
    """Map an AutomatedOutcome to its persisted post-moderation ListingStatus."""
    return _OUTCOME_TO_STATUS[outcome]


class AutomatedModerationService:
    """Use case that claims and moderates one eligible pending listing per transaction."""

    def __init__(
        self,
        uow: AutomatedModerationUnitOfWork,
        *,
        contention_defer_ms: Callable[[], int] | None = None,
        failure_defer_ms: int = 1000,
    ) -> None:
        if failure_defer_ms <= 0:
            raise ValueError("failure_defer_ms must be positive.")
        self._uow = uow
        self._contention_defer_ms = contention_defer_ms or (lambda: random.randint(100, 300))
        self._failure_defer_ms = failure_defer_ms

    def process_next_pending(self) -> ModerationPassResult:
        """Process at most one eligible pending listing in a READ COMMITTED transaction.

        Flow:
        1. Claim the oldest eligible pending listing (FOR UPDATE SKIP LOCKED).
        2. Load current banned keywords and run Stage 1 (R1).
        3. If R1 rejects, persist auto_rejected without locking the seller.
        4. If R1 clears, lock and load the seller (FOR NO KEY UPDATE NOWAIT), load the
           category, execute a fresh non-locking active duplicate SELECT, and run Stage 2.
        5. Atomically persist the decision via a guarded UPDATE and commit.
        6. Only after confirmed commit of auto_approved, immediately attempt publication
           of that specific listing in a separate READ COMMITTED transaction.
        """
        claimed: ClaimedPendingListing | None = None
        try:
            with self._uow.transaction() as tx:
                claimed = tx.claim_next_pending_listing()
                if claimed is None:
                    return ModerationPassResult(status=ModerationPassStatus.IDLE)

                banned_keywords = tx.load_banned_keywords()
                decision = evaluate_pre_duplicate_moderation(
                    listing=claimed.listing,
                    banned_keywords=banned_keywords,
                )
                if decision is None:
                    seller = tx.lock_and_load_seller(claimed.listing.seller_id)
                    category = tx.load_category(claimed.listing.category_id)
                    duplicate_check = tx.find_active_duplicates(
                        exclude_listing_id=claimed.listing.id,
                        identity=claimed.listing.duplicate_identity,
                    )
                    decision = evaluate_post_r1_moderation(
                        listing=claimed.listing,
                        seller=seller,
                        category=category,
                        duplicate_check=duplicate_check,
                    )

                target_status = outcome_to_listing_status(decision.outcome)
                persisted = tx.persist_automated_decision(
                    listing_id=claimed.listing.id,
                    expected_retry_generation=claimed.retry_generation,
                    target_status=target_status,
                    outcome=decision.outcome,
                    reasons=decision.reasons_as_dicts(),
                )
        except SellerLockContentionError:
            if claimed is None:
                raise
            defer_ms = self._contention_defer_ms()
            self._uow.defer_pending_listing(
                listing_id=claimed.listing.id,
                expected_retry_generation=claimed.retry_generation,
                defer_ms=defer_ms,
            )
            return ModerationPassResult(
                status=ModerationPassStatus.DEFERRED_CONTENTION,
                listing_id=claimed.listing.id,
                defer_ms=defer_ms,
            )
        except ModerationFactError as exc:
            logger.warning(
                "Automated moderation failed due to missing or invalid facts: "
                "listing_id=%s error_type=%s",
                claimed.listing.id if claimed is not None else None,
                type(exc).__name__,
            )
            if claimed is None:
                return ModerationPassResult(status=ModerationPassStatus.DEFERRED_FAILURE)
            self._uow.defer_pending_listing(
                listing_id=claimed.listing.id,
                expected_retry_generation=claimed.retry_generation,
                defer_ms=self._failure_defer_ms,
            )
            return ModerationPassResult(
                status=ModerationPassStatus.DEFERRED_FAILURE,
                listing_id=claimed.listing.id,
                defer_ms=self._failure_defer_ms,
            )
        except (DatabaseUnavailableError, DatabaseInternalError):
            raise
        except Exception:
            if claimed is not None:
                try:
                    self._uow.defer_pending_listing(
                        listing_id=claimed.listing.id,
                        expected_retry_generation=claimed.retry_generation,
                        defer_ms=self._failure_defer_ms,
                    )
                except Exception:
                    logger.warning(
                        "Failed to defer listing after unexpected error: listing_id=%s",
                        claimed.listing.id,
                    )
            raise

        if persisted is None:
            return ModerationPassResult(
                status=ModerationPassStatus.STALE_WRITE,
                listing_id=claimed.listing.id,
            )

        final_status = persisted.status
        if persisted.status is ListingStatus.AUTO_APPROVED:
            publication = self.publish_auto_approved(
                listing_id=persisted.listing_id,
                expected_retry_generation=claimed.retry_generation,
            )
            if publication.status is PublicationPassStatus.PUBLISHED:
                final_status = ListingStatus.PUBLISHED

        return ModerationPassResult(
            status=ModerationPassStatus.PROCESSED,
            listing_id=persisted.listing_id,
            listing_status=final_status,
            outcome=persisted.outcome,
        )

    def publish_auto_approved(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int | None = None,
    ) -> PublicationPassResult:
        """Attempt immediate publication of one specific eligible auto_approved listing."""
        return self._execute_publication(
            claim_fn=lambda tx: tx.claim_auto_approved_listing_by_id(
                listing_id=listing_id,
                expected_retry_generation=expected_retry_generation,
            ),
            empty_status=PublicationPassStatus.NOT_ELIGIBLE,
            requested_listing_id=listing_id,
        )

    def recover_next_auto_approved(self) -> PublicationPassResult:
        """Claim and publish the oldest eligible auto_approved listing for crash recovery."""
        return self._execute_publication(
            claim_fn=lambda tx: tx.claim_next_auto_approved_listing(),
            empty_status=PublicationPassStatus.IDLE,
        )

    def expire_next_published(self, *, ttl_seconds: int) -> ModerationPassResult:
        """Expire at most one published listing past its TTL in a READ COMMITTED transaction.

        Expiry is a lifecycle transition: it never re-runs R1-R5 and never touches decision
        fields. Lock order matches approvals (target listing, then seller NOWAIT) so a listing
        stays an active R3 duplicate until this transaction commits. Seller contention and
        confirmed item-specific failures (ModerationFactError) roll back and defer only this
        row; systemic database failures and unexpected exceptions propagate for slot backoff.
        """
        claimed: ClaimedExpirableListing | None = None
        try:
            with self._uow.transaction() as tx:
                claimed = tx.claim_next_expirable_listing(ttl_seconds=ttl_seconds)
                if claimed is None:
                    return ModerationPassResult(status=ModerationPassStatus.IDLE)
                tx.lock_seller(claimed.seller_id)
                expired_at = tx.persist_expiry(
                    listing_id=claimed.listing_id,
                    expected_retry_generation=claimed.retry_generation,
                    ttl_seconds=ttl_seconds,
                )
        except (DatabaseUnavailableError, DatabaseInternalError):
            raise
        except SellerLockContentionError:
            if claimed is None:
                raise
            return self._defer_expiry(
                claimed,
                self._contention_defer_ms(),
                ttl_seconds,
                ModerationPassStatus.DEFERRED_CONTENTION,
            )
        except ModerationFactError as exc:
            if claimed is None:
                raise
            logger.warning(
                "Listing expiry failed due to missing or invalid facts; deferring listing: "
                "listing_id=%s error_type=%s",
                claimed.listing_id,
                type(exc).__name__,
            )
            return self._defer_expiry(
                claimed,
                self._failure_defer_ms,
                ttl_seconds,
                ModerationPassStatus.DEFERRED_FAILURE,
            )

        return ModerationPassResult(
            status=(
                ModerationPassStatus.STALE_WRITE
                if expired_at is None
                else ModerationPassStatus.PROCESSED
            ),
            listing_id=claimed.listing_id,
            listing_status=None if expired_at is None else ListingStatus.EXPIRED,
        )

    def _defer_expiry(
        self,
        claimed: ClaimedExpirableListing,
        defer_ms: int,
        ttl_seconds: int,
        status: ModerationPassStatus,
    ) -> ModerationPassResult:
        """Apply the guarded post-rollback deferral to a TTL-eligible published listing."""
        self._uow.defer_published_listing(
            listing_id=claimed.listing_id,
            expected_retry_generation=claimed.retry_generation,
            defer_ms=defer_ms,
            ttl_seconds=ttl_seconds,
        )
        return ModerationPassResult(status=status, listing_id=claimed.listing_id, defer_ms=defer_ms)

    def _execute_publication(
        self,
        *,
        claim_fn: Callable[[AutomatedModerationTransaction], ClaimedAutoApprovedListing | None],
        empty_status: PublicationPassStatus,
        requested_listing_id: UUID | None = None,
    ) -> PublicationPassResult:
        """Execute a separate READ COMMITTED publication transaction without seller locking."""
        claimed: ClaimedAutoApprovedListing | None = None
        try:
            with self._uow.transaction() as tx:
                claimed = claim_fn(tx)
                if claimed is None:
                    return PublicationPassResult(
                        status=empty_status,
                        listing_id=requested_listing_id,
                    )
                persisted = tx.persist_publication(
                    listing_id=claimed.listing_id,
                    expected_retry_generation=claimed.retry_generation,
                )
        except DatabaseUnavailableError:
            raise
        except Exception as exc:
            if claimed is None:
                raise
            logger.warning(
                "Automated publication failed after claim; deferring listing: "
                "listing_id=%s error_type=%s",
                claimed.listing_id,
                type(exc).__name__,
            )
            try:
                self._uow.defer_auto_approved_listing(
                    listing_id=claimed.listing_id,
                    expected_retry_generation=claimed.retry_generation,
                    defer_ms=self._failure_defer_ms,
                )
            except DatabaseUnavailableError:
                raise
            except Exception as defer_exc:
                logger.warning(
                    "Failed to defer auto_approved listing after error: "
                    "listing_id=%s error_type=%s",
                    claimed.listing_id,
                    type(defer_exc).__name__,
                )
                raise exc from None
            return PublicationPassResult(
                status=PublicationPassStatus.DEFERRED_FAILURE,
                listing_id=claimed.listing_id,
                defer_ms=self._failure_defer_ms,
            )

        if persisted is None:
            return PublicationPassResult(
                status=PublicationPassStatus.STALE_WRITE,
                listing_id=claimed.listing_id,
            )

        return PublicationPassResult(
            status=PublicationPassStatus.PUBLISHED,
            listing_id=persisted.listing_id,
            published_at=persisted.published_at,
        )


@dataclass(frozen=True, slots=True)
class ResolveHumanDecisionCommand:
    """Validated inbound command for resolving a listing awaiting human review."""

    listing_id: UUID
    outcome: HumanOutcome
    moderator_id: str
    note: str | None = None


class HumanModerationService:
    """Application use case owning the atomic READ COMMITTED human-resolution transaction."""

    def __init__(self, uow: HumanModerationUnitOfWork) -> None:
        self._uow = uow

    def resolve(self, command: ResolveHumanDecisionCommand) -> ListingView:
        """Apply a human approve/reject decision atomically and return the committed view.

        Flow inside one READ COMMITTED transaction:
        1. Lock target listing by ID with FOR UPDATE (no SKIP LOCKED).
        2. Verify existence (404), needs_human status, valid automated escalation, and
           absence of any existing human decision (409).
        3. For approval only: acquire seller row lock (FOR NO KEY UPDATE, target-then-seller
           lock order, bounded by session lock_timeout), execute a fresh ordinary active
           duplicate SELECT, and reject with 409 duplicate_active_listing without mutating
           the listing if an active duplicate exists.
        4. Atomically persist human_outcome, structured HUMAN reason, human_decided_at,
           status (published/rejected), and published_at (approval only) via guarded UPDATE.
        5. Return the public ListingView only after confirmed commit.
        """
        reason = build_human_decision_reason(
            outcome=command.outcome,
            moderator_id=command.moderator_id,
            note=command.note,
        )
        with self._uow.transaction() as tx:
            locked = tx.lock_listing_for_human_decision(command.listing_id)
            if locked is None:
                raise ListingNotFoundForDecisionError()
            if not locked.is_eligible_for_human_decision:
                raise InvalidListingStatusError()

            if command.outcome is HumanOutcome.APPROVED:
                tx.lock_seller_for_approval(locked.listing.seller_id)
                duplicate_check = tx.find_active_duplicates(
                    exclude_listing_id=locked.listing.id,
                    identity=locked.listing.duplicate_identity,
                )
                if evaluate_r3_duplicate(locked.listing, duplicate_check) is not None:
                    raise DuplicateActiveListingError()

            persisted = tx.persist_human_decision(
                listing_id=locked.listing.id,
                outcome=command.outcome,
                reasons=[reason.to_dict()],
            )
            if persisted is None:
                raise InvalidListingStatusError()

        # Returned only after the transaction context manager commits without error.
        return persisted
