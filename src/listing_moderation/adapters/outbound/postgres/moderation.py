from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import Connection, DateTime, Engine, Select, Update, case, func, or_, select, update
from sqlalchemy.exc import DBAPIError

from listing_moderation.adapters.outbound.postgres.listings import (
    _PUBLIC_LISTING_COLUMNS,
    _extract_pg_sqlstate,
    _raise_classified_database_error,
    row_to_listing_view,
)
from listing_moderation.adapters.outbound.postgres.schema import (
    banned_keywords_table,
    categories_table,
    listings_table,
    sellers_table,
)
from listing_moderation.application.errors import (
    ApplicationError,
    DatabaseInternalError,
    RequeueError,
)
from listing_moderation.application.moderation import SellerLockContentionError
from listing_moderation.application.ports import (
    ClaimedAutoApprovedListing,
    ClaimedExpirableListing,
    ClaimedPendingListing,
    LockedListingForHumanDecision,
    PersistedAutomatedDecision,
    PersistedPublication,
)
from listing_moderation.domain.listings import (
    ACTIVE_LISTING_STATUSES,
    AutomatedOutcome,
    DuplicateIdentity,
    HumanOutcome,
    ListingStatus,
    ListingView,
)
from listing_moderation.domain.moderation import (
    ActiveDuplicateCandidate,
    DuplicateCheckResult,
    ModerationFactError,
    ModerationListingInput,
)
from listing_moderation.domain.reference_data import (
    BannedKeyword,
    Category,
    SeedValidationError,
    Seller,
)

_LOCK_NOT_AVAILABLE_SQLSTATE = "55P03"

# Minimal columns needed for automated moderation; intentionally excludes submission_payload.
_MODERATION_CLAIM_COLUMNS = (
    listings_table.c.id,
    listings_table.c.seller_id,
    listings_table.c.category_id,
    listings_table.c.title,
    listings_table.c.description,
    listings_table.c.price_vnd,
    listings_table.c.retry_generation,
    listings_table.c.failure_count,
    listings_table.c.next_attempt_at,
)

# Minimal columns needed for publication; excludes payload, content, and seller/category refs.
_PUBLICATION_CLAIM_COLUMNS = (
    listings_table.c.id,
    listings_table.c.retry_generation,
    listings_table.c.failure_count,
    listings_table.c.next_attempt_at,
)

# Minimal columns needed for expiry: target identity, seller lock key, and stale-write guard.
_EXPIRY_CLAIM_COLUMNS = (
    listings_table.c.id,
    listings_table.c.seller_id,
    listings_table.c.retry_generation,
    listings_table.c.failure_count,
    listings_table.c.next_attempt_at,
)

# Minimal columns needed for human-decision locking & R3 check; excludes payload and retry fields.
_HUMAN_DECISION_LOCK_COLUMNS = (
    listings_table.c.id,
    listings_table.c.seller_id,
    listings_table.c.category_id,
    listings_table.c.title,
    listings_table.c.description,
    listings_table.c.price_vnd,
    listings_table.c.status,
    listings_table.c.automated_outcome,
    listings_table.c.automated_reasons.is_not(None).label("has_automated_reasons"),
    listings_table.c.automated_decided_at.is_not(None).label("has_automated_decided_at"),
    listings_table.c.human_outcome.is_not(None).label("has_human_outcome"),
    listings_table.c.human_reasons.is_not(None).label("has_human_reasons"),
    listings_table.c.human_decided_at.is_not(None).label("has_human_decided_at"),
    listings_table.c.published_at.is_not(None).label("has_published_at"),
    listings_table.c.expired_at.is_not(None).label("has_expired_at"),
)

_ACTIVE_STATUS_VALUES: tuple[str, ...] = tuple(
    sorted(status.value for status in ACTIVE_LISTING_STATUSES)
)


def _eligible_pending_predicates() -> tuple[Any, ...]:
    """Shared eligibility guards for pending automated moderation reads and writes."""
    return (
        listings_table.c.status == ListingStatus.PENDING.value,
        listings_table.c.automated_outcome.is_(None),
        listings_table.c.automated_reasons.is_(None),
        listings_table.c.automated_decided_at.is_(None),
        listings_table.c.processing_blocked_at.is_(None),
        or_(
            listings_table.c.next_attempt_at.is_(None),
            listings_table.c.next_attempt_at <= func.now(),
        ),
    )


def _eligible_auto_approved_predicates() -> tuple[Any, ...]:
    """Shared eligibility guards for auto_approved publication reads, writes, and deferrals."""
    return (
        listings_table.c.status == ListingStatus.AUTO_APPROVED.value,
        listings_table.c.automated_outcome == AutomatedOutcome.APPROVED.value,
        listings_table.c.automated_reasons.is_not(None),
        listings_table.c.automated_decided_at.is_not(None),
        listings_table.c.human_outcome.is_(None),
        listings_table.c.human_reasons.is_(None),
        listings_table.c.human_decided_at.is_(None),
        listings_table.c.published_at.is_(None),
        listings_table.c.expired_at.is_(None),
        listings_table.c.processing_blocked_at.is_(None),
        or_(
            listings_table.c.next_attempt_at.is_(None),
            listings_table.c.next_attempt_at <= func.now(),
        ),
    )


def _eligible_published_predicates(clock: Any) -> tuple[Any, ...]:
    """Shared guards for published listings awaiting expiry, evaluated against ``clock``."""
    return (
        listings_table.c.status == ListingStatus.PUBLISHED.value,
        listings_table.c.published_at.is_not(None),
        listings_table.c.expired_at.is_(None),
        listings_table.c.processing_blocked_at.is_(None),
        or_(
            listings_table.c.next_attempt_at.is_(None),
            listings_table.c.next_attempt_at <= clock,
        ),
    )


def build_ttl_due_predicate(ttl_seconds: int, clock: Any) -> Any:
    """Inclusive TTL eligibility: published_at + ttl <= clock (no stored expires_at)."""
    if ttl_seconds <= 0:
        raise ValueError("ttl_seconds must be a positive integer.")
    ttl = func.make_interval(0, 0, 0, 0, 0, 0, float(ttl_seconds))
    return listings_table.c.published_at <= clock - ttl


def _eligible_needs_human_predicates() -> tuple[Any, ...]:
    """Shared eligibility guards for atomic human moderation resolution writes."""
    return (
        listings_table.c.status == ListingStatus.NEEDS_HUMAN.value,
        listings_table.c.automated_outcome == AutomatedOutcome.ESCALATED.value,
        listings_table.c.automated_reasons.is_not(None),
        listings_table.c.automated_decided_at.is_not(None),
        listings_table.c.human_outcome.is_(None),
        listings_table.c.human_reasons.is_(None),
        listings_table.c.human_decided_at.is_(None),
        listings_table.c.published_at.is_(None),
        listings_table.c.expired_at.is_(None),
    )


def build_claim_pending_listing_query() -> Select[Any]:
    """Build the oldest-eligible pending claim query using FOR UPDATE SKIP LOCKED.

    Orders strictly by (created_at ASC, id ASC) so eligible retries are never starved
    behind newer fresh submissions while skipping blocked and future-deferred rows.
    """
    return (
        select(*_MODERATION_CLAIM_COLUMNS)
        .where(*_eligible_pending_predicates())
        .order_by(listings_table.c.created_at.asc(), listings_table.c.id.asc())
        .limit(1)
        .with_for_update(skip_locked=True)
    )


def build_lock_seller_query(seller_id: str) -> Select[Any]:
    """Build the seller row lock and fact query using FOR NO KEY UPDATE NOWAIT."""
    return (
        select(
            sellers_table.c.id,
            sellers_table.c.name,
            sellers_table.c.trust_score,
            sellers_table.c.verified,
            sellers_table.c.note,
        )
        .where(sellers_table.c.id == seller_id)
        .with_for_update(key_share=True, nowait=True)
    )


def build_active_duplicates_query(
    *,
    exclude_listing_id: UUID,
    identity: DuplicateIdentity,
) -> Select[Any]:
    """Build the fresh ordinary non-locking SELECT for the first deterministic R3 duplicate."""
    return (
        select(
            listings_table.c.id,
            listings_table.c.status,
            listings_table.c.seller_id,
            listings_table.c.category_id,
            listings_table.c.price_vnd,
            listings_table.c.normalized_title,
            listings_table.c.normalized_description,
        )
        .where(
            listings_table.c.seller_id == identity.seller_id,
            listings_table.c.category_id == identity.category_id,
            listings_table.c.price_vnd == identity.price_vnd,
            listings_table.c.normalized_title == identity.normalized_title,
            listings_table.c.normalized_description == identity.normalized_description,
            listings_table.c.status.in_(_ACTIVE_STATUS_VALUES),
            listings_table.c.id != exclude_listing_id,
        )
        .order_by(listings_table.c.id.asc())
        .limit(1)
    )


def build_persist_automated_decision_query(
    *,
    listing_id: UUID,
    expected_retry_generation: int,
    target_status: ListingStatus,
    outcome: AutomatedOutcome,
    reasons: list[dict[str, Any]],
) -> Update:
    """Build the guarded atomic UPDATE persisting an automated moderation decision."""
    return (
        update(listings_table)
        .where(
            listings_table.c.id == listing_id,
            listings_table.c.retry_generation == expected_retry_generation,
            *_eligible_pending_predicates(),
        )
        .values(
            status=target_status.value,
            automated_outcome=outcome.value,
            automated_reasons=reasons,
            automated_decided_at=func.now(),
            failure_count=0,
            next_attempt_at=None,
            last_error_code=None,
            last_failed_at=None,
        )
        .returning(
            listings_table.c.id,
            listings_table.c.status,
            listings_table.c.automated_outcome,
            listings_table.c.automated_decided_at,
        )
    )


def _build_defer_listing_query(
    *,
    listing_id: UUID,
    expected_retry_generation: int,
    defer_ms: int,
    eligibility_predicates: tuple[Any, ...],
    expected_failure_count: int,
    expected_next_attempt_at: datetime | None,
) -> Update:
    """Build a guarded UPDATE deferring next_attempt_at using PostgreSQL database time."""
    if defer_ms <= 0:
        raise ValueError("defer_ms must be a positive integer.")
    defer_seconds = defer_ms / 1000.0
    observed = (
        listings_table.c.failure_count == expected_failure_count,
        listings_table.c.next_attempt_at.is_not_distinct_from(expected_next_attempt_at),
    )
    return (
        update(listings_table)
        .where(
            listings_table.c.id == listing_id,
            listings_table.c.retry_generation == expected_retry_generation,
            *eligibility_predicates,
            *observed,
        )
        .values(
            next_attempt_at=func.now() + func.make_interval(0, 0, 0, 0, 0, 0, defer_seconds),
        )
        .returning(listings_table.c.id)
    )


def build_defer_pending_listing_query(
    *,
    listing_id: UUID,
    expected_retry_generation: int,
    defer_ms: int,
    expected_failure_count: int,
    expected_next_attempt_at: datetime | None,
) -> Update:
    """Build the guarded UPDATE deferring next_attempt_at for an eligible pending listing.

    Requires the row to still be pending, undecided, unblocked, at the expected
    retry_generation, and currently eligible (next_attempt_at IS NULL or <= now()),
    preventing stale defers from overwriting decisions or shortening newer schedules.
    """
    return _build_defer_listing_query(
        expected_failure_count=expected_failure_count,
        expected_next_attempt_at=expected_next_attempt_at,
        listing_id=listing_id,
        expected_retry_generation=expected_retry_generation,
        defer_ms=defer_ms,
        eligibility_predicates=_eligible_pending_predicates(),
    )


def build_claim_auto_approved_listing_by_id_query(
    *,
    listing_id: UUID,
    expected_retry_generation: int | None = None,
) -> Select[Any]:
    """Build the targeted lock query for immediate publication using FOR UPDATE SKIP LOCKED."""
    predicates: list[Any] = [
        listings_table.c.id == listing_id,
        *_eligible_auto_approved_predicates(),
    ]
    if expected_retry_generation is not None:
        predicates.append(listings_table.c.retry_generation == expected_retry_generation)
    return select(*_PUBLICATION_CLAIM_COLUMNS).where(*predicates).with_for_update(skip_locked=True)


def build_claim_next_auto_approved_listing_query() -> Select[Any]:
    """Build the oldest-first publication recovery claim query using FOR UPDATE SKIP LOCKED."""
    return (
        select(*_PUBLICATION_CLAIM_COLUMNS)
        .where(*_eligible_auto_approved_predicates())
        .order_by(listings_table.c.created_at.asc(), listings_table.c.id.asc())
        .limit(1)
        .with_for_update(skip_locked=True)
    )


def build_persist_publication_query(
    *,
    listing_id: UUID,
    expected_retry_generation: int,
) -> Update:
    """Build the guarded atomic UPDATE transitioning auto_approved -> published."""
    return (
        update(listings_table)
        .where(
            listings_table.c.id == listing_id,
            listings_table.c.retry_generation == expected_retry_generation,
            *_eligible_auto_approved_predicates(),
        )
        .values(
            status=ListingStatus.PUBLISHED.value,
            published_at=func.now(),
            failure_count=0,
            next_attempt_at=None,
            last_error_code=None,
            last_failed_at=None,
        )
        .returning(
            listings_table.c.id,
            listings_table.c.status,
            listings_table.c.published_at,
        )
    )


def build_defer_auto_approved_listing_query(
    *,
    listing_id: UUID,
    expected_retry_generation: int,
    defer_ms: int,
    expected_failure_count: int,
    expected_next_attempt_at: datetime | None,
) -> Update:
    """Build the guarded UPDATE deferring next_attempt_at for an eligible auto_approved listing."""
    return _build_defer_listing_query(
        expected_failure_count=expected_failure_count,
        expected_next_attempt_at=expected_next_attempt_at,
        listing_id=listing_id,
        expected_retry_generation=expected_retry_generation,
        defer_ms=defer_ms,
        eligibility_predicates=_eligible_auto_approved_predicates(),
    )


def build_claim_next_expirable_listing_query(ttl_seconds: int) -> Select[Any]:
    """Build the oldest-published-first expiry claim using FOR UPDATE SKIP LOCKED.

    Uses the stable ``now()`` so the TTL cutoff can bound a scan of
    ix_listings_expiry_candidates (published_at ASC, id ASC WHERE status = 'published').
    """
    return (
        select(*_EXPIRY_CLAIM_COLUMNS)
        .where(
            *_eligible_published_predicates(func.now()),
            build_ttl_due_predicate(ttl_seconds, func.now()),
        )
        .order_by(listings_table.c.published_at.asc(), listings_table.c.id.asc())
        .limit(1)
        .with_for_update(skip_locked=True)
    )


def build_persist_expiry_query(
    *,
    listing_id: UUID,
    expected_retry_generation: int,
    ttl_seconds: int,
) -> Update:
    """Build the guarded published -> expired UPDATE, rechecked on the live database clock.

    ``clock_timestamp()`` is read after the target and seller locks are held, unlike ``now()``
    (transaction start). Only status, expired_at, and failure metadata change.
    """
    clock = func.clock_timestamp(type_=DateTime(timezone=True))
    return (
        update(listings_table)
        .where(
            listings_table.c.id == listing_id,
            listings_table.c.retry_generation == expected_retry_generation,
            *_eligible_published_predicates(clock),
            build_ttl_due_predicate(ttl_seconds, clock),
        )
        .values(
            status=ListingStatus.EXPIRED.value,
            expired_at=clock,
            failure_count=0,
            next_attempt_at=None,
            last_error_code=None,
            last_failed_at=None,
        )
        .returning(listings_table.c.expired_at)
    )


def build_defer_published_listing_query(
    *,
    listing_id: UUID,
    expected_retry_generation: int,
    defer_ms: int,
    ttl_seconds: int,
    expected_failure_count: int,
    expected_next_attempt_at: datetime | None,
) -> Update:
    """Build the guarded UPDATE deferring next_attempt_at for a TTL-eligible published listing."""
    return _build_defer_listing_query(
        expected_failure_count=expected_failure_count,
        expected_next_attempt_at=expected_next_attempt_at,
        listing_id=listing_id,
        expected_retry_generation=expected_retry_generation,
        defer_ms=defer_ms,
        eligibility_predicates=(
            *_eligible_published_predicates(func.now()),
            build_ttl_due_predicate(ttl_seconds, func.now()),
        ),
    )


def build_record_item_failure_query(
    *,
    listing_id: UUID,
    phase: ListingStatus,
    expected_retry_generation: int,
    expected_failure_count: int,
    expected_next_attempt_at: datetime | None,
    ttl_seconds: int | None = None,
) -> Update:
    """Charge only the still-eligible observation, after its processing rollback.

    Count and schedule compare-and-set prevents a delayed recorder overwriting a
    subsequent attempt, even when that attempt's retry deadline has already elapsed.
    """
    if not 0 <= expected_failure_count < 5:
        raise ValueError("Expected failure count must be between zero and four.")
    if phase is ListingStatus.PENDING:
        eligibility = _eligible_pending_predicates()
    elif phase is ListingStatus.AUTO_APPROVED:
        eligibility = _eligible_auto_approved_predicates()
    elif phase is ListingStatus.PUBLISHED and ttl_seconds is not None:
        eligibility = (
            *_eligible_published_predicates(func.clock_timestamp()),
            build_ttl_due_predicate(ttl_seconds, func.clock_timestamp()),
        )
    else:
        raise ValueError("Failure recording requires an eligible processing phase and TTL.")
    clock = func.clock_timestamp(type_=DateTime(timezone=True))
    count = listings_table.c.failure_count + 1
    return (
        update(listings_table)
        .where(
            listings_table.c.id == listing_id,
            listings_table.c.retry_generation == expected_retry_generation,
            listings_table.c.failure_count == expected_failure_count,
            listings_table.c.next_attempt_at.is_not_distinct_from(expected_next_attempt_at),
            *eligibility,
        )
        .values(
            failure_count=count,
            last_failed_at=clock,
            last_error_code="invalid_item_facts",
            next_attempt_at=case(
                (count >= 5, None),
                else_=clock + func.make_interval(0, 0, 0, 0, 0, 0,
                                                 float(2 ** expected_failure_count)),
            ),
            processing_blocked_at=case((count >= 5, clock), else_=None),
        )
        .returning(listings_table.c.id)
    )


def build_lock_listing_for_human_decision_query(listing_id: UUID) -> Select[Any]:
    """Build the target listing row lock query using FOR UPDATE (without SKIP LOCKED)."""
    return (
        select(*_HUMAN_DECISION_LOCK_COLUMNS)
        .where(listings_table.c.id == listing_id)
        .with_for_update()
    )


def build_lock_seller_for_approval_query(seller_id: str, *, nowait: bool = False) -> Select[Any]:
    """Build the seller-only row lock (FOR NO KEY UPDATE, optionally NOWAIT)."""
    return (
        select(sellers_table.c.id)
        .where(sellers_table.c.id == seller_id)
        .with_for_update(key_share=True, nowait=nowait)
    )


def build_persist_human_decision_query(
    *,
    listing_id: UUID,
    outcome: HumanOutcome,
    reasons: list[dict[str, Any]],
) -> Update:
    """Build the guarded atomic UPDATE persisting human resolution (and publication on approve)."""
    values: dict[str, Any] = {
        "status": (
            ListingStatus.PUBLISHED.value
            if outcome is HumanOutcome.APPROVED
            else ListingStatus.REJECTED.value
        ),
        "human_outcome": outcome.value,
        "human_reasons": reasons,
        "human_decided_at": func.now(),
    }
    if outcome is HumanOutcome.APPROVED:
        values["published_at"] = func.now()
    return (
        update(listings_table)
        .where(
            listings_table.c.id == listing_id,
            *_eligible_needs_human_predicates(),
        )
        .values(**values)
        .returning(*_PUBLIC_LISTING_COLUMNS)
    )


def _find_active_duplicates(
    conn: Connection,
    *,
    exclude_listing_id: UUID,
    identity: DuplicateIdentity,
) -> DuplicateCheckResult:
    """Execute the shared fresh ordinary non-locking R3 active-duplicate lookup."""
    row = (
        conn.execute(
            build_active_duplicates_query(
                exclude_listing_id=exclude_listing_id,
                identity=identity,
            )
        )
        .mappings()
        .one_or_none()
    )
    if row is None:
        return DuplicateCheckResult.no_match()
    candidate = ActiveDuplicateCandidate(
        listing_id=row["id"],
        status=ListingStatus(row["status"]),
        identity=DuplicateIdentity(
            seller_id=row["seller_id"],
            category_id=row["category_id"],
            price_vnd=row["price_vnd"],
            normalized_title=row["normalized_title"],
            normalized_description=row["normalized_description"],
        ),
    )
    return DuplicateCheckResult.completed((candidate,))


class PostgresAutomatedModerationTransaction:
    """Adapter executing automated moderation queries on a single caller-owned connection."""

    def __init__(self, conn: Connection) -> None:
        self._conn = conn

    def claim_next_pending_listing(self) -> ClaimedPendingListing | None:
        row = self._conn.execute(build_claim_pending_listing_query()).mappings().one_or_none()
        if row is None:
            return None
        listing = ModerationListingInput(
            id=row["id"],
            seller_id=row["seller_id"],
            category_id=row["category_id"],
            title=row["title"],
            description=row["description"],
            price_vnd=row["price_vnd"],
        )
        return ClaimedPendingListing(
            listing=listing, retry_generation=row["retry_generation"],
            failure_count=row["failure_count"], next_attempt_at=row["next_attempt_at"],
        )

    def load_banned_keywords(self) -> tuple[BannedKeyword, ...]:
        stmt = select(
            banned_keywords_table.c.term,
            banned_keywords_table.c.normalized_term,
        ).order_by(banned_keywords_table.c.normalized_term.asc())
        rows = self._conn.execute(stmt).mappings().all()
        if not rows:
            raise DatabaseInternalError()
        try:
            return tuple(
                BannedKeyword(term=row["term"], normalized_term=row["normalized_term"])
                for row in rows
            )
        except SeedValidationError:
            raise DatabaseInternalError() from None

    def lock_and_load_seller(self, seller_id: str) -> Seller:
        row = self._execute_nowait(build_lock_seller_query(seller_id))
        if row is None:
            raise ModerationFactError(f"Missing seller reference record '{seller_id}'.")
        try:
            return Seller(
                id=row["id"],
                name=row["name"],
                trust_score=row["trust_score"],
                verified=row["verified"],
                note=row["note"],
            )
        except SeedValidationError as exc:
            raise ModerationFactError(str(exc)) from exc

    def load_category(self, category_id: str) -> Category:
        stmt = select(
            categories_table.c.id,
            categories_table.c.name,
            categories_table.c.median_price_vnd,
        ).where(categories_table.c.id == category_id)
        row = self._conn.execute(stmt).mappings().one_or_none()
        if row is None:
            raise ModerationFactError(f"Missing category reference record '{category_id}'.")
        try:
            return Category(
                id=row["id"],
                name=row["name"],
                median_price_vnd=row["median_price_vnd"],
            )
        except SeedValidationError as exc:
            raise ModerationFactError(str(exc)) from exc

    def find_active_duplicates(
        self,
        *,
        exclude_listing_id: UUID,
        identity: DuplicateIdentity,
    ) -> DuplicateCheckResult:
        return _find_active_duplicates(
            self._conn,
            exclude_listing_id=exclude_listing_id,
            identity=identity,
        )

    def persist_automated_decision(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        target_status: ListingStatus,
        outcome: AutomatedOutcome,
        reasons: list[dict[str, Any]],
    ) -> PersistedAutomatedDecision | None:
        stmt = build_persist_automated_decision_query(
            listing_id=listing_id,
            expected_retry_generation=expected_retry_generation,
            target_status=target_status,
            outcome=outcome,
            reasons=reasons,
        )
        row = self._conn.execute(stmt).mappings().one_or_none()
        if row is None:
            return None
        return PersistedAutomatedDecision(
            listing_id=row["id"],
            status=ListingStatus(row["status"]),
            outcome=AutomatedOutcome(row["automated_outcome"]),
            decided_at=row["automated_decided_at"],
        )

    def claim_auto_approved_listing_by_id(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int | None = None,
    ) -> ClaimedAutoApprovedListing | None:
        stmt = build_claim_auto_approved_listing_by_id_query(
            listing_id=listing_id,
            expected_retry_generation=expected_retry_generation,
        )
        row = self._conn.execute(stmt).mappings().one_or_none()
        if row is None:
            return None
        return ClaimedAutoApprovedListing(
            listing_id=row["id"],
            retry_generation=row["retry_generation"],
            failure_count=row["failure_count"],
            next_attempt_at=row["next_attempt_at"],
        )

    def claim_next_auto_approved_listing(self) -> ClaimedAutoApprovedListing | None:
        row = (
            self._conn.execute(build_claim_next_auto_approved_listing_query())
            .mappings()
            .one_or_none()
        )
        if row is None:
            return None
        return ClaimedAutoApprovedListing(
            listing_id=row["id"],
            retry_generation=row["retry_generation"],
            failure_count=row["failure_count"],
            next_attempt_at=row["next_attempt_at"],
        )

    def persist_publication(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
    ) -> PersistedPublication | None:
        stmt = build_persist_publication_query(
            listing_id=listing_id,
            expected_retry_generation=expected_retry_generation,
        )
        row = self._conn.execute(stmt).mappings().one_or_none()
        if row is None:
            return None
        return PersistedPublication(
            listing_id=row["id"],
            status=ListingStatus(row["status"]),
            published_at=row["published_at"],
        )

    def claim_next_expirable_listing(self, *, ttl_seconds: int) -> ClaimedExpirableListing | None:
        row = (
            self._conn.execute(build_claim_next_expirable_listing_query(ttl_seconds))
            .mappings()
            .one_or_none()
        )
        if row is None:
            return None
        return ClaimedExpirableListing(
            listing_id=row["id"],
            seller_id=row["seller_id"],
            retry_generation=row["retry_generation"],
            failure_count=row["failure_count"],
            next_attempt_at=row["next_attempt_at"],
        )

    def lock_seller(self, seller_id: str) -> None:
        stmt = build_lock_seller_for_approval_query(seller_id, nowait=True)
        if self._execute_nowait(stmt) is None:
            raise ModerationFactError(f"Missing seller reference record '{seller_id}'.")

    def persist_expiry(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        ttl_seconds: int,
    ) -> datetime | None:
        stmt = build_persist_expiry_query(
            listing_id=listing_id,
            expected_retry_generation=expected_retry_generation,
            ttl_seconds=ttl_seconds,
        )
        return self._conn.execute(stmt).scalar_one_or_none()

    def _execute_nowait(self, stmt: Select[Any]) -> Any:
        """Execute a NOWAIT row lock, mapping SQLSTATE 55P03 to seller lock contention."""
        try:
            return self._conn.execute(stmt).mappings().one_or_none()
        except DBAPIError as exc:
            if _extract_pg_sqlstate(exc) == _LOCK_NOT_AVAILABLE_SQLSTATE:
                raise SellerLockContentionError() from None
            raise


class PostgresAutomatedModerationUnitOfWork:
    """Opens READ COMMITTED worker transactions and separate guarded defer transactions."""

    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    @contextmanager
    def transaction(self) -> Iterator[PostgresAutomatedModerationTransaction]:
        try:
            with self._engine.connect() as conn, conn.begin():
                yield PostgresAutomatedModerationTransaction(conn)
        except (ApplicationError, ModerationFactError):
            raise
        except Exception as exc:
            _raise_classified_database_error(exc, operation="automated moderation")

    def _execute_defer(self, stmt: Update, *, operation: str) -> bool:
        try:
            with self._engine.connect() as conn, conn.begin():
                return conn.execute(stmt).scalar_one_or_none() is not None
        except ApplicationError:
            raise
        except Exception as exc:
            _raise_classified_database_error(exc, operation=operation)

    def inspect_blocked(self, *, limit: int = 20) -> list[dict[str, Any]]:
        """Bounded deterministic operator projection; contains no listing content."""
        if not 1 <= limit <= 100:
            raise ValueError("Limit must be between 1 and 100.")
        columns = (
            listings_table.c.id, listings_table.c.status, listings_table.c.failure_count,
            listings_table.c.last_error_code, listings_table.c.last_failed_at,
            listings_table.c.processing_blocked_at, listings_table.c.retry_generation,
        )
        try:
            with self._engine.connect() as conn:
                rows = conn.execute(
                    select(*columns)
                    .where(listings_table.c.processing_blocked_at.is_not(None))
                    .order_by(
                        listings_table.c.processing_blocked_at.asc(), listings_table.c.id.asc(),
                    )
                    .limit(limit)
                ).mappings().all()
                return [dict(row) for row in rows]
        except Exception as exc:
            _raise_classified_database_error(exc, operation="blocked inspection")

    def requeue_blocked(self, listing_id: UUID) -> int:
        """Lock, verify and clear only retry state; return the committed new generation.

        A published row may be requeued with TTL disabled or not yet due. Clearing
        its block never forces expiry: the normal worker claim still enforces TTL.
        """
        try:
            with self._engine.connect() as conn, conn.begin():
                row = conn.execute(
                    select(listings_table.c.status, listings_table.c.processing_blocked_at,
                           listings_table.c.retry_generation)
                    .where(listings_table.c.id == listing_id)
                    .with_for_update()
                ).mappings().one_or_none()
                if row is None:
                    raise RequeueError("Listing does not exist.")
                if row["processing_blocked_at"] is None or row["status"] not in (
                    "pending", "auto_approved", "published",
                ):
                    raise RequeueError("Listing is not blocked in an eligible processing phase.")
                generation = conn.execute(
                    update(listings_table)
                    .where(
                        listings_table.c.id == listing_id,
                        listings_table.c.status == row["status"],
                        listings_table.c.retry_generation == row["retry_generation"],
                        listings_table.c.processing_blocked_at.is_not(None),
                    )
                    .values(
                        failure_count=0, next_attempt_at=None, last_failed_at=None,
                        last_error_code=None, processing_blocked_at=None,
                        retry_generation=listings_table.c.retry_generation + 1,
                    )
                    .returning(listings_table.c.retry_generation)
                ).scalar_one()
            return generation
        except RequeueError:
            raise
        except Exception as exc:
            _raise_classified_database_error(exc, operation="blocked requeue")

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
        stmt = build_record_item_failure_query(
            listing_id=listing_id, phase=phase,
            expected_retry_generation=expected_retry_generation,
            expected_failure_count=expected_failure_count,
            expected_next_attempt_at=expected_next_attempt_at,
            ttl_seconds=ttl_seconds,
        )
        return self._execute_defer(stmt, operation="item failure recording")

    def defer_pending_listing(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        defer_ms: int,
        expected_failure_count: int,
        expected_next_attempt_at: datetime | None,
    ) -> bool:
        stmt = build_defer_pending_listing_query(
            expected_failure_count=expected_failure_count,
            expected_next_attempt_at=expected_next_attempt_at,
            listing_id=listing_id,
            expected_retry_generation=expected_retry_generation,
            defer_ms=defer_ms,
        )
        return self._execute_defer(stmt, operation="pending listing deferral")

    def defer_auto_approved_listing(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        defer_ms: int,
        expected_failure_count: int,
        expected_next_attempt_at: datetime | None,
    ) -> bool:
        stmt = build_defer_auto_approved_listing_query(
            expected_failure_count=expected_failure_count,
            expected_next_attempt_at=expected_next_attempt_at,
            listing_id=listing_id,
            expected_retry_generation=expected_retry_generation,
            defer_ms=defer_ms,
        )
        return self._execute_defer(stmt, operation="auto_approved listing deferral")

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
        stmt = build_defer_published_listing_query(
            expected_failure_count=expected_failure_count,
            expected_next_attempt_at=expected_next_attempt_at,
            listing_id=listing_id,
            expected_retry_generation=expected_retry_generation,
            defer_ms=defer_ms,
            ttl_seconds=ttl_seconds,
        )
        return self._execute_defer(stmt, operation="published listing deferral")


class PostgresHumanModerationTransaction:
    """Adapter executing human-resolution queries on a single caller-owned connection."""

    def __init__(self, conn: Connection) -> None:
        self._conn = conn

    def lock_listing_for_human_decision(
        self,
        listing_id: UUID,
    ) -> LockedListingForHumanDecision | None:
        row = (
            self._conn.execute(build_lock_listing_for_human_decision_query(listing_id))
            .mappings()
            .one_or_none()
        )
        if row is None:
            return None
        listing = ModerationListingInput(
            id=row["id"],
            seller_id=row["seller_id"],
            category_id=row["category_id"],
            title=row["title"],
            description=row["description"],
            price_vnd=row["price_vnd"],
        )
        return LockedListingForHumanDecision(
            listing=listing,
            status=ListingStatus(row["status"]),
            automated_outcome=(
                AutomatedOutcome(row["automated_outcome"])
                if row["automated_outcome"] is not None
                else None
            ),
            has_automated_reasons=bool(row["has_automated_reasons"]),
            has_automated_decided_at=bool(row["has_automated_decided_at"]),
            has_human_decision=bool(
                row["has_human_outcome"]
                or row["has_human_reasons"]
                or row["has_human_decided_at"]
            ),
            has_lifecycle_timestamps=bool(row["has_published_at"] or row["has_expired_at"]),
        )

    def lock_seller_for_approval(self, seller_id: str) -> None:
        row = self._conn.execute(build_lock_seller_for_approval_query(seller_id)).one_or_none()
        if row is None:
            raise ModerationFactError(f"Missing seller reference record '{seller_id}'.")

    def find_active_duplicates(
        self,
        *,
        exclude_listing_id: UUID,
        identity: DuplicateIdentity,
    ) -> DuplicateCheckResult:
        return _find_active_duplicates(
            self._conn,
            exclude_listing_id=exclude_listing_id,
            identity=identity,
        )

    def persist_human_decision(
        self,
        *,
        listing_id: UUID,
        outcome: HumanOutcome,
        reasons: list[dict[str, Any]],
    ) -> ListingView | None:
        stmt = build_persist_human_decision_query(
            listing_id=listing_id,
            outcome=outcome,
            reasons=reasons,
        )
        row = self._conn.execute(stmt).mappings().one_or_none()
        if row is None:
            return None
        return row_to_listing_view(row)


class PostgresHumanModerationUnitOfWork:
    """Opens READ COMMITTED transactions for atomic human moderation resolution."""

    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    @contextmanager
    def transaction(self) -> Iterator[PostgresHumanModerationTransaction]:
        try:
            with self._engine.connect() as conn, conn.begin():
                yield PostgresHumanModerationTransaction(conn)
        except (ApplicationError, ModerationFactError):
            raise
        except Exception as exc:
            _raise_classified_database_error(exc, operation="human moderation")
