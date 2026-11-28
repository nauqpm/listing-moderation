from __future__ import annotations

import threading
import time
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy.dialects import postgresql

from listing_moderation.adapters.inbound.worker import (
    ModerationWorkerPool,
    compute_backoff_seconds,
    create_worker_engine,
)
from listing_moderation.adapters.outbound.postgres.moderation import (
    build_active_duplicates_query,
    build_claim_auto_approved_listing_by_id_query,
    build_claim_next_auto_approved_listing_query,
    build_claim_pending_listing_query,
    build_defer_auto_approved_listing_query,
    build_defer_pending_listing_query,
    build_lock_seller_query,
    build_persist_automated_decision_query,
    build_persist_publication_query,
)
from listing_moderation.application.errors import DatabaseInternalError, DatabaseUnavailableError
from listing_moderation.application.moderation import (
    AutomatedModerationService,
    ModerationPassResult,
    ModerationPassStatus,
    PublicationPassResult,
    PublicationPassStatus,
    SellerLockContentionError,
    outcome_to_listing_status,
)
from listing_moderation.application.ports import (
    ClaimedAutoApprovedListing,
    ClaimedPendingListing,
    PersistedAutomatedDecision,
    PersistedPublication,
)
from listing_moderation.config import Settings
from listing_moderation.domain.listings import AutomatedOutcome, DuplicateIdentity, ListingStatus
from listing_moderation.domain.moderation import (
    ActiveDuplicateCandidate,
    DuplicateCheckResult,
    ModerationFactError,
    ModerationListingInput,
)
from listing_moderation.domain.reference_data import BannedKeyword, Category, Seller

pytestmark = pytest.mark.unit


def _compile_pg(stmt: Any) -> str:
    return str(stmt.compile(dialect=postgresql.dialect()))


def _sample_listing(**overrides: Any) -> ModerationListingInput:
    defaults: dict[str, Any] = {
        "id": uuid4(),
        "seller_id": "s-1002",
        "category_id": "c-phones",
        "title": "iPhone 15 Pro",
        "description": "Clean device",
        "price_vnd": 6_000_000,
    }
    defaults.update(overrides)
    return ModerationListingInput(**defaults)


def _sample_seller(**overrides: Any) -> Seller:
    defaults: dict[str, Any] = {
        "id": "s-1002",
        "name": "Tran Thi B",
        "trust_score": 64,
        "verified": True,
        "note": "ordinary",
    }
    defaults.update(overrides)
    return Seller(**defaults)


def _sample_category(**overrides: Any) -> Category:
    defaults: dict[str, Any] = {
        "id": "c-phones",
        "name": "Mobile Phones",
        "median_price_vnd": 6_000_000,
    }
    defaults.update(overrides)
    return Category(**defaults)


class _FakeModerationTx:
    def __init__(
        self,
        *,
        claimed: ClaimedPendingListing | None,
        banned_keywords: tuple[BannedKeyword, ...] = (BannedKeyword.from_term("replica"),),
        seller: Seller | Exception | None = None,
        category: Category | Exception | None = None,
        duplicate_check: DuplicateCheckResult | Exception | None = None,
        persist_returns_none: bool = False,
        persist_error: Exception | None = None,
        claimed_auto_approved: ClaimedAutoApprovedListing | None = None,
        auto_claim_for_published: bool = True,
        publish_returns_none: bool = False,
        publish_claim_error: Exception | None = None,
        publish_persist_error: Exception | None = None,
    ) -> None:
        self.claimed = claimed
        self.banned_keywords = banned_keywords
        self.seller = seller if seller is not None else _sample_seller()
        self.category = category if category is not None else _sample_category()
        self.duplicate_check = (
            duplicate_check if duplicate_check is not None else DuplicateCheckResult.no_match()
        )
        self.persist_returns_none = persist_returns_none
        self.persist_error = persist_error
        self.claimed_auto_approved = claimed_auto_approved
        self.auto_claim_for_published = auto_claim_for_published
        self.publish_returns_none = publish_returns_none
        self.publish_claim_error = publish_claim_error
        self.publish_persist_error = publish_persist_error
        self.calls: list[str] = []
        self.persisted_args: dict[str, Any] | None = None
        self.published_args: dict[str, Any] | None = None

    def claim_next_pending_listing(self) -> ClaimedPendingListing | None:
        self.calls.append("claim")
        return self.claimed

    def load_banned_keywords(self) -> tuple[BannedKeyword, ...]:
        self.calls.append("keywords")
        return self.banned_keywords

    def lock_and_load_seller(self, seller_id: str) -> Seller:
        self.calls.append(f"lock_seller:{seller_id}")
        if isinstance(self.seller, Exception):
            raise self.seller
        return self.seller

    def load_category(self, category_id: str) -> Category:
        self.calls.append(f"category:{category_id}")
        if isinstance(self.category, Exception):
            raise self.category
        return self.category

    def find_active_duplicates(
        self,
        *,
        exclude_listing_id: UUID,
        identity: DuplicateIdentity,
    ) -> DuplicateCheckResult:
        self.calls.append(f"duplicates:{exclude_listing_id}")
        if isinstance(self.duplicate_check, Exception):
            raise self.duplicate_check
        return self.duplicate_check

    def persist_automated_decision(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        target_status: ListingStatus,
        outcome: AutomatedOutcome,
        reasons: list[dict[str, Any]],
    ) -> PersistedAutomatedDecision | None:
        self.calls.append(f"persist:{target_status.value}")
        self.persisted_args = {
            "listing_id": listing_id,
            "expected_retry_generation": expected_retry_generation,
            "target_status": target_status,
            "outcome": outcome,
            "reasons": reasons,
        }
        if self.persist_error is not None:
            raise self.persist_error
        if self.persist_returns_none:
            return None
        return PersistedAutomatedDecision(
            listing_id=listing_id,
            status=target_status,
            outcome=outcome,
            decided_at=datetime.now(UTC),
        )

    def claim_auto_approved_listing_by_id(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int | None = None,
    ) -> ClaimedAutoApprovedListing | None:
        self.calls.append(f"claim_publish_by_id:{listing_id}")
        if self.publish_claim_error is not None:
            raise self.publish_claim_error
        if self.claimed_auto_approved is not None:
            return self.claimed_auto_approved
        if not self.auto_claim_for_published:
            return None
        return ClaimedAutoApprovedListing(
            listing_id=listing_id,
            retry_generation=expected_retry_generation or 0,
        )

    def claim_next_auto_approved_listing(self) -> ClaimedAutoApprovedListing | None:
        self.calls.append("claim_publish_recovery")
        if self.publish_claim_error is not None:
            raise self.publish_claim_error
        return self.claimed_auto_approved

    def persist_publication(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
    ) -> PersistedPublication | None:
        self.calls.append(f"persist_publish:{listing_id}")
        self.published_args = {
            "listing_id": listing_id,
            "expected_retry_generation": expected_retry_generation,
        }
        if self.publish_persist_error is not None:
            raise self.publish_persist_error
        if self.publish_returns_none:
            return None
        return PersistedPublication(
            listing_id=listing_id,
            status=ListingStatus.PUBLISHED,
            published_at=datetime.now(UTC),
        )


class _FakeModerationUoW:
    def __init__(
        self,
        tx: _FakeModerationTx,
        *,
        commit_error: Exception | None = None,
        second_tx_commit_error: Exception | None = None,
        second_tx_open_error: Exception | None = None,
    ) -> None:
        self.tx = tx
        self.commit_error = commit_error
        self.second_tx_commit_error = second_tx_commit_error
        self.second_tx_open_error = second_tx_open_error
        self.tx_count = 0
        self.commit_count = 0
        self.rollback_count = 0
        self.failure_calls: list[dict[str, Any]] = []
        self.committed = False
        self.rolled_back = False
        self.deferred_calls: list[tuple[UUID, int, int]] = []
        self.deferred_auto_approved_calls: list[tuple[UUID, int, int]] = []

    @contextmanager
    def transaction(self):
        self.tx_count += 1
        current_tx = self.tx_count
        if current_tx == 2 and self.second_tx_open_error is not None:
            raise self.second_tx_open_error
        try:
            yield self.tx
        except Exception:
            self.rolled_back = True
            self.rollback_count += 1
            raise
        if current_tx == 1 and self.commit_error is not None:
            raise self.commit_error
        if current_tx == 2 and self.second_tx_commit_error is not None:
            raise self.second_tx_commit_error
        self.committed = True
        self.commit_count += 1

    def record_item_failure(self, **kwargs: Any) -> bool:
        assert self.rollback_count > 0
        self.failure_calls.append(kwargs)
        return True

    def defer_pending_listing(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        defer_ms: int,
        **observed: Any,
    ) -> bool:
        self.deferred_calls.append((listing_id, expected_retry_generation, defer_ms))
        return True

    def defer_auto_approved_listing(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        defer_ms: int,
        **observed: Any,
    ) -> bool:
        self.deferred_auto_approved_calls.append((listing_id, expected_retry_generation, defer_ms))
        return True


def test_sql_builders_enforce_locking_projection_and_guard_invariants() -> None:
    claim_sql = _compile_pg(build_claim_pending_listing_query())
    assert "submission_payload" not in claim_sql
    assert "FOR UPDATE SKIP LOCKED" in claim_sql
    assert "processing_blocked_at IS NULL" in claim_sql
    assert "next_attempt_at IS NULL OR listings.next_attempt_at <= now()" in claim_sql
    assert "ORDER BY listings.created_at ASC, listings.id ASC" in claim_sql

    seller_sql = _compile_pg(build_lock_seller_query("s-1002"))
    assert "FOR NO KEY UPDATE NOWAIT" in seller_sql

    dup_sql = _compile_pg(
        build_active_duplicates_query(
            exclude_listing_id=uuid4(),
            identity=DuplicateIdentity.from_listing_content(
                seller_id="s-1002",
                category_id="c-phones",
                price_vnd=6_000_000,
                title="Phone",
                description="Clean",
            ),
        )
    )
    assert "FOR UPDATE" not in dup_sql
    assert "FOR SHARE" not in dup_sql
    assert "SKIP LOCKED" not in dup_sql
    assert "listings.id !=" in dup_sql
    assert "listings.normalized_title =" in dup_sql
    assert "listings.normalized_description =" in dup_sql
    assert "LIMIT" in dup_sql

    persist_sql = _compile_pg(
        build_persist_automated_decision_query(
            listing_id=uuid4(),
            expected_retry_generation=0,
            target_status=ListingStatus.AUTO_APPROVED,
            outcome=AutomatedOutcome.APPROVED,
            reasons=[{"rule_id": "DEFAULT", "message": "ok"}],
        )
    )
    assert "listings.status =" in persist_sql
    assert "listings.automated_outcome IS NULL" in persist_sql
    assert "listings.automated_reasons IS NULL" in persist_sql
    assert "listings.automated_decided_at IS NULL" in persist_sql
    assert "listings.processing_blocked_at IS NULL" in persist_sql
    assert "listings.retry_generation =" in persist_sql
    assert "failure_count=" in persist_sql

    defer_sql = _compile_pg(
        build_defer_pending_listing_query(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=uuid4(),
            expected_retry_generation=2,
            defer_ms=200,
        )
    )
    assert "make_interval" in defer_sql
    assert "listings.failure_count =" in defer_sql
    assert "listings.automated_outcome IS NULL" in defer_sql
    assert "listings.automated_reasons IS NULL" in defer_sql
    assert "listings.automated_decided_at IS NULL" in defer_sql
    assert "listings.processing_blocked_at IS NULL" in defer_sql
    assert "listings.retry_generation =" in defer_sql
    assert "next_attempt_at IS NULL OR listings.next_attempt_at <= now()" in defer_sql

    pub_claim_id_sql = _compile_pg(
        build_claim_auto_approved_listing_by_id_query(
            listing_id=uuid4(),
            expected_retry_generation=2,
        )
    )
    assert "submission_payload" not in pub_claim_id_sql
    assert "sellers" not in pub_claim_id_sql
    assert "FOR UPDATE SKIP LOCKED" in pub_claim_id_sql
    assert "listings.status =" in pub_claim_id_sql
    assert "listings.automated_outcome =" in pub_claim_id_sql
    assert "listings.human_outcome IS NULL" in pub_claim_id_sql
    assert "listings.published_at IS NULL" in pub_claim_id_sql
    assert "listings.expired_at IS NULL" in pub_claim_id_sql
    assert "listings.processing_blocked_at IS NULL" in pub_claim_id_sql
    assert "listings.retry_generation =" in pub_claim_id_sql
    assert "next_attempt_at IS NULL OR listings.next_attempt_at <= now()" in pub_claim_id_sql

    pub_recovery_sql = _compile_pg(build_claim_next_auto_approved_listing_query())
    assert "submission_payload" not in pub_recovery_sql
    assert "sellers" not in pub_recovery_sql
    assert "FOR UPDATE SKIP LOCKED" in pub_recovery_sql
    assert "ORDER BY listings.created_at ASC, listings.id ASC" in pub_recovery_sql
    assert "LIMIT" in pub_recovery_sql
    assert "listings.published_at IS NULL" in pub_recovery_sql
    assert "listings.processing_blocked_at IS NULL" in pub_recovery_sql

    pub_persist_sql = _compile_pg(
        build_persist_publication_query(
            listing_id=uuid4(),
            expected_retry_generation=2,
        )
    )
    assert "published_at=now()" in pub_persist_sql
    assert "failure_count=" in pub_persist_sql
    assert "next_attempt_at=" in pub_persist_sql
    assert "last_error_code=" in pub_persist_sql
    assert "last_failed_at=" in pub_persist_sql
    assert "automated_outcome=" not in pub_persist_sql
    assert "automated_reasons=" not in pub_persist_sql
    assert "automated_decided_at=" not in pub_persist_sql
    assert "listings.status =" in pub_persist_sql
    assert "listings.retry_generation =" in pub_persist_sql
    assert "listings.published_at IS NULL" in pub_persist_sql

    pub_defer_sql = _compile_pg(
        build_defer_auto_approved_listing_query(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=uuid4(),
            expected_retry_generation=2,
            defer_ms=1000,
        )
    )
    assert "make_interval" in pub_defer_sql
    assert "listings.failure_count =" in pub_defer_sql
    assert "listings.status =" in pub_defer_sql
    assert "listings.published_at IS NULL" in pub_defer_sql
    assert "listings.processing_blocked_at IS NULL" in pub_defer_sql
    assert "listings.retry_generation =" in pub_defer_sql
    assert "next_attempt_at IS NULL OR listings.next_attempt_at <= now()" in pub_defer_sql


@pytest.mark.parametrize(
    ("outcome", "expected_status"),
    [
        (AutomatedOutcome.APPROVED, ListingStatus.AUTO_APPROVED),
        (AutomatedOutcome.REJECTED, ListingStatus.AUTO_REJECTED),
        (AutomatedOutcome.ESCALATED, ListingStatus.NEEDS_HUMAN),
    ],
)
def test_outcome_to_listing_status_mapping(
    outcome: AutomatedOutcome, expected_status: ListingStatus
) -> None:
    assert outcome_to_listing_status(outcome) is expected_status


def test_r1_rejection_persists_without_seller_lock_category_or_duplicate_lookup() -> None:
    listing = _sample_listing(title="Replica phone")
    tx = _FakeModerationTx(claimed=ClaimedPendingListing(listing=listing, retry_generation=0))
    uow = _FakeModerationUoW(tx)
    service = AutomatedModerationService(uow)

    result = service.process_next_pending()

    assert result.status is ModerationPassStatus.PROCESSED
    assert result.listing_status is ListingStatus.AUTO_REJECTED
    assert result.outcome is AutomatedOutcome.REJECTED
    assert tx.calls == ["claim", "keywords", "persist:auto_rejected"]
    assert uow.committed is True
    assert uow.deferred_calls == []


def test_r1_clear_executes_staged_lock_order_and_immediately_publishes_in_separate_tx() -> None:
    listing = _sample_listing()
    tx = _FakeModerationTx(claimed=ClaimedPendingListing(listing=listing, retry_generation=3))
    uow = _FakeModerationUoW(tx)
    service = AutomatedModerationService(uow)

    result = service.process_next_pending()

    assert result.status is ModerationPassStatus.PROCESSED
    assert result.listing_status is ListingStatus.PUBLISHED
    assert result.outcome is AutomatedOutcome.APPROVED
    assert tx.calls == [
        "claim",
        "keywords",
        "lock_seller:s-1002",
        "category:c-phones",
        f"duplicates:{listing.id}",
        "persist:auto_approved",
        f"claim_publish_by_id:{listing.id}",
        f"persist_publish:{listing.id}",
    ]
    assert tx.persisted_args is not None
    assert tx.persisted_args["expected_retry_generation"] == 3
    assert tx.published_args == {
        "listing_id": listing.id,
        "expected_retry_generation": 3,
    }
    assert uow.tx_count == 2
    assert uow.commit_count == 2
    assert uow.committed is True


def test_immediate_publication_skipped_when_moderation_commit_is_uncertain() -> None:
    listing = _sample_listing()
    tx = _FakeModerationTx(claimed=ClaimedPendingListing(listing=listing, retry_generation=0))
    uow = _FakeModerationUoW(tx, commit_error=DatabaseUnavailableError())
    service = AutomatedModerationService(uow)

    with pytest.raises(DatabaseUnavailableError):
        service.process_next_pending()

    assert uow.tx_count == 1
    assert uow.commit_count == 0
    assert tx.published_args is None
    assert f"claim_publish_by_id:{listing.id}" not in tx.calls


def test_immediate_publication_failure_preserves_approval_and_propagates_unexpected() -> None:
    listing = _sample_listing()
    tx = _FakeModerationTx(
        claimed=ClaimedPendingListing(listing=listing, retry_generation=2),
        publish_persist_error=RuntimeError("simulated publish rollback"),
    )
    uow = _FakeModerationUoW(tx)
    service = AutomatedModerationService(uow)

    with pytest.raises(RuntimeError):
        service.process_next_pending()

    assert uow.tx_count == 2
    assert uow.commit_count == 1
    assert uow.rollback_count == 1
    assert uow.deferred_calls == []
    assert uow.deferred_auto_approved_calls == []
    assert uow.failure_calls == []


def test_immediate_publication_handles_already_claimed_or_published_safely() -> None:
    listing = _sample_listing()
    tx = _FakeModerationTx(
        claimed=ClaimedPendingListing(listing=listing, retry_generation=1),
        auto_claim_for_published=False,
    )
    uow = _FakeModerationUoW(tx)
    service = AutomatedModerationService(uow)

    result = service.process_next_pending()

    assert result.status is ModerationPassStatus.PROCESSED
    assert result.listing_status is ListingStatus.AUTO_APPROVED
    assert result.outcome is AutomatedOutcome.APPROVED
    assert uow.tx_count == 2
    assert uow.commit_count == 2
    assert tx.published_args is None
    assert uow.deferred_auto_approved_calls == []


def test_recover_next_auto_approved_publishes_without_seller_lock_or_rules() -> None:
    listing_id = uuid4()
    tx = _FakeModerationTx(
        claimed=None,
        claimed_auto_approved=ClaimedAutoApprovedListing(
            listing_id=listing_id,
            retry_generation=4,
        ),
    )
    uow = _FakeModerationUoW(tx)
    service = AutomatedModerationService(uow)

    result = service.recover_next_auto_approved()

    assert result.status is PublicationPassStatus.PUBLISHED
    assert result.listing_id == listing_id
    assert result.published_at is not None
    assert tx.calls == ["claim_publish_recovery", f"persist_publish:{listing_id}"]
    assert tx.published_args == {
        "listing_id": listing_id,
        "expected_retry_generation": 4,
    }
    assert uow.tx_count == 1
    assert uow.commit_count == 1


def test_recover_next_auto_approved_idle_and_db_unavailable_do_not_defer() -> None:
    tx_idle = _FakeModerationTx(claimed=None, claimed_auto_approved=None)
    uow_idle = _FakeModerationUoW(tx_idle)
    assert (
        AutomatedModerationService(uow_idle).recover_next_auto_approved().status
        is PublicationPassStatus.IDLE
    )

    listing_id = uuid4()
    tx_err = _FakeModerationTx(
        claimed=None,
        claimed_auto_approved=ClaimedAutoApprovedListing(listing_id=listing_id, retry_generation=0),
        publish_persist_error=DatabaseUnavailableError(),
    )
    uow_err = _FakeModerationUoW(tx_err)
    with pytest.raises(DatabaseUnavailableError):
        AutomatedModerationService(uow_err).recover_next_auto_approved()
    assert uow_err.rollback_count == 1
    assert uow_err.deferred_auto_approved_calls == []

    # Pre-claim DatabaseInternalError is systemic (no item claimed) and propagates without deferral.
    tx_pre_claim = _FakeModerationTx(
        claimed=None,
        publish_claim_error=DatabaseInternalError(),
    )
    uow_pre_claim = _FakeModerationUoW(tx_pre_claim)
    with pytest.raises(DatabaseInternalError):
        AutomatedModerationService(uow_pre_claim).recover_next_auto_approved()
    assert uow_pre_claim.deferred_auto_approved_calls == []

    # Post-claim DatabaseInternalError remains systemic.
    tx_post_claim = _FakeModerationTx(
        claimed=None,
        claimed_auto_approved=ClaimedAutoApprovedListing(listing_id=listing_id, retry_generation=3),
        publish_persist_error=DatabaseInternalError(),
    )
    uow_post_claim = _FakeModerationUoW(tx_post_claim)
    with pytest.raises(DatabaseInternalError):
        AutomatedModerationService(uow_post_claim).recover_next_auto_approved()
    assert uow_post_claim.rollback_count == 1
    assert uow_post_claim.deferred_auto_approved_calls == []
    assert uow_post_claim.failure_calls == []


def test_r3_duplicate_after_seller_lock_persists_auto_rejected() -> None:
    listing = _sample_listing()
    other_id = uuid4()
    dup = ActiveDuplicateCandidate(
        listing_id=other_id,
        status=ListingStatus.AUTO_APPROVED,
        identity=listing.duplicate_identity,
    )
    tx = _FakeModerationTx(
        claimed=ClaimedPendingListing(listing=listing, retry_generation=0),
        duplicate_check=DuplicateCheckResult.completed((dup,)),
    )
    uow = _FakeModerationUoW(tx)
    service = AutomatedModerationService(uow)

    result = service.process_next_pending()

    assert result.status is ModerationPassStatus.PROCESSED
    assert result.listing_status is ListingStatus.AUTO_REJECTED
    assert result.outcome is AutomatedOutcome.REJECTED
    assert tx.persisted_args is not None
    assert tx.persisted_args["reasons"][0]["rule_id"] == "R3"
    assert tx.persisted_args["reasons"][0]["detail"]["duplicate_listing_id"] == str(other_id)


def test_seller_lock_contention_rolls_back_and_defers_within_documented_window() -> None:
    listing = _sample_listing()
    tx = _FakeModerationTx(
        claimed=ClaimedPendingListing(listing=listing, retry_generation=4),
        seller=SellerLockContentionError(),
    )
    uow = _FakeModerationUoW(tx)
    service = AutomatedModerationService(uow, contention_defer_ms=lambda: 175)

    result = service.process_next_pending()

    assert result == ModerationPassResult(
        status=ModerationPassStatus.DEFERRED_CONTENTION,
        listing_id=listing.id,
        defer_ms=175,
    )
    assert uow.rolled_back is True
    assert uow.committed is False
    assert uow.deferred_calls == [(listing.id, 4, 175)]


def test_missing_reference_facts_roll_back_and_defer_without_approving() -> None:
    listing = _sample_listing()
    tx = _FakeModerationTx(
        claimed=ClaimedPendingListing(listing=listing, retry_generation=1),
        category=ModerationFactError("Missing category"),
    )
    uow = _FakeModerationUoW(tx)
    service = AutomatedModerationService(uow)

    result = service.process_next_pending()

    assert result == ModerationPassResult(
        status=ModerationPassStatus.DEFERRED_FAILURE,
        listing_id=listing.id,
        defer_ms=1000,
    )
    assert uow.rolled_back is True
    assert uow.committed is False
    assert tx.persisted_args is None
    assert uow.deferred_calls == []
    assert uow.failure_calls[0]["phase"] is ListingStatus.PENDING


def test_stale_write_returns_stale_status_without_error() -> None:
    listing = _sample_listing()
    tx = _FakeModerationTx(
        claimed=ClaimedPendingListing(listing=listing, retry_generation=0),
        persist_returns_none=True,
    )
    uow = _FakeModerationUoW(tx)
    service = AutomatedModerationService(uow)

    result = service.process_next_pending()

    assert result.status is ModerationPassStatus.STALE_WRITE
    assert result.listing_id == listing.id


def test_database_unavailable_propagates_without_deferral() -> None:
    listing = _sample_listing()
    tx = _FakeModerationTx(
        claimed=ClaimedPendingListing(listing=listing, retry_generation=0),
        persist_error=DatabaseUnavailableError(),
    )
    uow = _FakeModerationUoW(tx)
    service = AutomatedModerationService(uow)

    with pytest.raises(DatabaseUnavailableError):
        service.process_next_pending()

    assert uow.rolled_back is True
    assert uow.deferred_calls == []


def test_worker_settings_defaults_and_bounds() -> None:
    settings = Settings()
    assert settings.worker_concurrency == 2
    assert settings.worker_poll_interval_ms == 200
    assert settings.worker_contention_defer_min_ms == 100
    assert settings.worker_contention_defer_max_ms == 300
    assert settings.worker_shutdown_timeout_seconds == 15.0

    with pytest.raises(ValidationError):
        Settings(worker_contention_defer_min_ms=400, worker_contention_defer_max_ms=200)

    engine = create_worker_engine(settings)
    try:
        assert engine.pool.size() == 2
        assert engine.pool._max_overflow == 0
    finally:
        engine.dispose()


def test_backoff_computation_and_worker_pool_lifecycle() -> None:
    assert compute_backoff_seconds(consecutive_errors=1, base_ms=1000, max_ms=30000) == 1.0
    assert compute_backoff_seconds(consecutive_errors=2, base_ms=1000, max_ms=30000) == 2.0
    assert compute_backoff_seconds(consecutive_errors=6, base_ms=1000, max_ms=30000) == 30.0

    call_count = 0
    lock = threading.Lock()
    processed_event = threading.Event()

    class _StubService:
        def recover_next_auto_approved(self) -> PublicationPassResult:
            return PublicationPassResult(status=PublicationPassStatus.IDLE)

        def process_next_pending(self) -> ModerationPassResult:
            nonlocal call_count
            with lock:
                call_count += 1
                current = call_count
            if current == 1:
                raise DatabaseUnavailableError()
            if current == 2:
                raise DatabaseInternalError()
            processed_event.set()
            return ModerationPassResult(status=ModerationPassStatus.IDLE)

    pool = ModerationWorkerPool(
        _StubService(),  # type: ignore[arg-type]
        concurrency=2,
        poll_interval_ms=20,
        error_backoff_ms=20,
        max_error_backoff_ms=40,
    )
    pool.start()
    try:
        assert processed_event.wait(timeout=2.0)
        assert pool.is_running is True
    finally:
        start = time.monotonic()
        assert pool.stop(timeout=2.0) is True
        assert time.monotonic() - start < 1.5
    assert pool.is_running is False


def test_worker_pool_stops_claiming_new_work_after_stop_signal_while_finishing_in_flight() -> None:
    in_flight = threading.Event()
    release = threading.Event()
    calls = 0

    class _SlowService:
        def recover_next_auto_approved(self) -> PublicationPassResult:
            return PublicationPassResult(status=PublicationPassStatus.IDLE)

        def process_next_pending(self) -> ModerationPassResult:
            nonlocal calls
            calls += 1
            in_flight.set()
            assert release.wait(timeout=2.0)
            return ModerationPassResult(status=ModerationPassStatus.PROCESSED, listing_id=uuid4())

    pool = ModerationWorkerPool(
        _SlowService(),  # type: ignore[arg-type]
        concurrency=1,
        poll_interval_ms=10,
    )
    pool.start()
    try:
        assert in_flight.wait(timeout=2.0)
        pool.request_stop()
        release.set()
        assert pool.join(timeout=2.0) is True
    finally:
        release.set()
        pool.stop(timeout=2.0)

    assert calls == 1


def test_worker_exception_logs_omit_sensitive_details(caplog: pytest.LogCaptureFixture) -> None:
    secret_sentinel = "SUPER_SECRET_DB_PASSWORD_123"
    title_sentinel = "SENSITIVE_RAW_LISTING_TITLE_XYZ"
    seen_event = threading.Event()

    class _ExplodingService:
        def recover_next_auto_approved(self) -> PublicationPassResult:
            return PublicationPassResult(status=PublicationPassStatus.IDLE)

        def process_next_pending(self) -> ModerationPassResult:
            seen_event.set()
            raise RuntimeError(f"DETAIL: {secret_sentinel} title={title_sentinel}")

    pool = ModerationWorkerPool(
        _ExplodingService(),  # type: ignore[arg-type]
        concurrency=1,
        poll_interval_ms=10,
        error_backoff_ms=50,
        max_error_backoff_ms=50,
    )
    with caplog.at_level("WARNING"):
        pool.start()
        try:
            assert seen_event.wait(timeout=2.0)
            time.sleep(0.03)
        finally:
            assert pool.stop(timeout=2.0) is True

    combined = "\n".join(record.getMessage() for record in caplog.records)
    assert "RuntimeError" in combined
    assert secret_sentinel not in combined
    assert title_sentinel not in combined


def test_worker_cycle_runs_recovery_before_pending_without_starving_pending() -> None:
    events: list[str] = []
    done = threading.Event()

    class _FairCycleService:
        def recover_next_auto_approved(self) -> PublicationPassResult:
            events.append("recover")
            return PublicationPassResult(
                status=PublicationPassStatus.PUBLISHED,
                listing_id=uuid4(),
                published_at=datetime.now(UTC),
            )

        def process_next_pending(self) -> ModerationPassResult:
            events.append("pending")
            if len(events) >= 6:
                done.set()
            return ModerationPassResult(
                status=ModerationPassStatus.PROCESSED,
                listing_id=uuid4(),
                listing_status=ListingStatus.PUBLISHED,
                outcome=AutomatedOutcome.APPROVED,
            )

    pool = ModerationWorkerPool(
        _FairCycleService(),  # type: ignore[arg-type]
        concurrency=1,
        poll_interval_ms=500,
    )
    pool.start()
    try:
        assert done.wait(timeout=2.0)
    finally:
        assert pool.stop(timeout=2.0) is True

    # Under continuous recovery workload, each cycle executes recovery first, then pending.
    assert events[:6] == ["recover", "pending", "recover", "pending", "recover", "pending"]


def test_worker_pool_skips_pending_when_stop_requested_during_recovery() -> None:
    in_recovery = threading.Event()
    release = threading.Event()
    pending_called = False

    class _StopDuringRecoveryService:
        def recover_next_auto_approved(self) -> PublicationPassResult:
            in_recovery.set()
            assert release.wait(timeout=2.0)
            return PublicationPassResult(
                status=PublicationPassStatus.PUBLISHED,
                listing_id=uuid4(),
                published_at=datetime.now(UTC),
            )

        def process_next_pending(self) -> ModerationPassResult:
            nonlocal pending_called
            pending_called = True
            return ModerationPassResult(status=ModerationPassStatus.IDLE)

    pool = ModerationWorkerPool(
        _StopDuringRecoveryService(),  # type: ignore[arg-type]
        concurrency=1,
        poll_interval_ms=20,
    )
    pool.start()
    try:
        assert in_recovery.wait(timeout=2.0)
        pool.request_stop()
        release.set()
        assert pool.join(timeout=2.0) is True
    finally:
        release.set()
        pool.stop(timeout=2.0)

    assert pending_called is False


def test_worker_isolates_item_recovery_failure_from_pending_while_backing_off_systemic_db_error(
) -> None:
    events: list[str] = []
    done = threading.Event()
    recovery_attempts = 0

    class _MixedRecoveryErrorService:
        def recover_next_auto_approved(self) -> PublicationPassResult:
            nonlocal recovery_attempts
            recovery_attempts += 1
            if recovery_attempts == 1:
                # Item-specific failure: deferred, must NOT block pending moderation in same cycle.
                events.append("recover_deferred_failure")
                return PublicationPassResult(
                    status=PublicationPassStatus.DEFERRED_FAILURE,
                    listing_id=uuid4(),
                    defer_ms=1000,
                )
            if recovery_attempts == 2:
                # Systemic DB outage: must skip pending moderation and trigger slot backoff.
                events.append("recover_db_unavailable")
                raise DatabaseUnavailableError()
            events.append("recover_idle")
            return PublicationPassResult(status=PublicationPassStatus.IDLE)

        def process_next_pending(self) -> ModerationPassResult:
            events.append("pending")
            if events.count("pending") >= 2:
                done.set()
            return ModerationPassResult(status=ModerationPassStatus.IDLE)

    pool = ModerationWorkerPool(
        _MixedRecoveryErrorService(),  # type: ignore[arg-type]
        concurrency=1,
        poll_interval_ms=20,
        error_backoff_ms=20,
        max_error_backoff_ms=40,
    )
    pool.start()
    try:
        assert done.wait(timeout=2.0)
    finally:
        assert pool.stop(timeout=2.0) is True

    assert events[:4] == [
        "recover_deferred_failure",
        "pending",
        "recover_db_unavailable",
        "recover_idle",
    ]
    assert events[4] == "pending"
