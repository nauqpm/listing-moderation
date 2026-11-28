from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from uuid import UUID

from sqlalchemy import Connection, Engine, Select, Update, func, or_, select, update
from sqlalchemy.exc import DBAPIError

from listing_moderation.adapters.outbound.postgres.listings import (
    _extract_pg_sqlstate,
    _raise_classified_database_error,
)
from listing_moderation.adapters.outbound.postgres.schema import (
    banned_keywords_table,
    categories_table,
    listings_table,
    sellers_table,
)
from listing_moderation.application.errors import ApplicationError
from listing_moderation.application.moderation import SellerLockContentionError
from listing_moderation.application.ports import (
    ClaimedAutoApprovedListing,
    ClaimedPendingListing,
    PersistedAutomatedDecision,
    PersistedPublication,
)
from listing_moderation.domain.listings import (
    ACTIVE_LISTING_STATUSES,
    AutomatedOutcome,
    DuplicateIdentity,
    ListingStatus,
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
)

# Minimal columns needed for publication; excludes payload, content, and seller/category refs.
_PUBLICATION_CLAIM_COLUMNS = (
    listings_table.c.id,
    listings_table.c.retry_generation,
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
) -> Update:
    """Build a guarded UPDATE deferring next_attempt_at using PostgreSQL database time."""
    if defer_ms <= 0:
        raise ValueError("defer_ms must be a positive integer.")
    defer_seconds = defer_ms / 1000.0
    return (
        update(listings_table)
        .where(
            listings_table.c.id == listing_id,
            listings_table.c.retry_generation == expected_retry_generation,
            *eligibility_predicates,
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
) -> Update:
    """Build the guarded UPDATE deferring next_attempt_at for an eligible pending listing.

    Requires the row to still be pending, undecided, unblocked, at the expected
    retry_generation, and currently eligible (next_attempt_at IS NULL or <= now()),
    preventing stale defers from overwriting decisions or shortening newer schedules.
    """
    return _build_defer_listing_query(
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
) -> Update:
    """Build the guarded UPDATE deferring next_attempt_at for an eligible auto_approved listing."""
    return _build_defer_listing_query(
        listing_id=listing_id,
        expected_retry_generation=expected_retry_generation,
        defer_ms=defer_ms,
        eligibility_predicates=_eligible_auto_approved_predicates(),
    )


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
        return ClaimedPendingListing(listing=listing, retry_generation=row["retry_generation"])

    def load_banned_keywords(self) -> tuple[BannedKeyword, ...]:
        stmt = select(
            banned_keywords_table.c.term,
            banned_keywords_table.c.normalized_term,
        ).order_by(banned_keywords_table.c.normalized_term.asc())
        rows = self._conn.execute(stmt).mappings().all()
        try:
            return tuple(
                BannedKeyword(term=row["term"], normalized_term=row["normalized_term"])
                for row in rows
            )
        except SeedValidationError as exc:
            raise ModerationFactError(str(exc)) from exc

    def lock_and_load_seller(self, seller_id: str) -> Seller:
        try:
            row = self._conn.execute(build_lock_seller_query(seller_id)).mappings().one_or_none()
        except DBAPIError as exc:
            if _extract_pg_sqlstate(exc) == _LOCK_NOT_AVAILABLE_SQLSTATE:
                raise SellerLockContentionError() from None
            raise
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
        row = (
            self._conn.execute(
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

    def defer_pending_listing(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        defer_ms: int,
    ) -> bool:
        stmt = build_defer_pending_listing_query(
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
    ) -> bool:
        stmt = build_defer_auto_approved_listing_query(
            listing_id=listing_id,
            expected_retry_generation=expected_retry_generation,
            defer_ms=defer_ms,
        )
        return self._execute_defer(stmt, operation="auto_approved listing deferral")
