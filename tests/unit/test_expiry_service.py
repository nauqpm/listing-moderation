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

from listing_moderation.adapters.inbound.worker import ModerationWorkerPool, build_worker_pool
from listing_moderation.adapters.outbound.postgres.moderation import (
    build_claim_next_expirable_listing_query,
    build_defer_published_listing_query,
    build_lock_seller_for_approval_query,
    build_persist_expiry_query,
    build_ttl_due_predicate,
)
from listing_moderation.application.errors import DatabaseInternalError, DatabaseUnavailableError
from listing_moderation.application.moderation import (
    AutomatedModerationService,
    ModerationPassResult,
    ModerationPassStatus,
    PublicationPassResult,
    PublicationPassStatus,
    SellerLockContentionError,
)
from listing_moderation.application.ports import ClaimedExpirableListing
from listing_moderation.config import MAX_LISTING_TTL_SECONDS, Settings
from listing_moderation.domain.listings import ListingStatus
from listing_moderation.domain.moderation import ModerationFactError

pytestmark = pytest.mark.unit


def _compile_pg(stmt: Any) -> str:
    return str(stmt.compile(dialect=postgresql.dialect()))


class _FakeExpiryTx:
    def __init__(
        self,
        *,
        claimed: ClaimedExpirableListing | None = None,
        claim_error: Exception | None = None,
        lock_error: Exception | None = None,
        persist_error: Exception | None = None,
        persist_returns_none: bool = False,
    ) -> None:
        self.claimed = claimed
        self.claim_error = claim_error
        self.lock_error = lock_error
        self.persist_error = persist_error
        self.persist_returns_none = persist_returns_none
        self.calls: list[str] = []
        self.persist_args: dict[str, Any] | None = None

    def claim_next_expirable_listing(self, *, ttl_seconds: int) -> ClaimedExpirableListing | None:
        self.calls.append(f"claim_expiry:{ttl_seconds}")
        if self.claim_error is not None:
            raise self.claim_error
        return self.claimed

    def lock_seller(self, seller_id: str) -> None:
        self.calls.append(f"lock_seller:{seller_id}")
        if self.lock_error is not None:
            raise self.lock_error

    def persist_expiry(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        ttl_seconds: int,
    ) -> datetime | None:
        self.calls.append(f"persist_expiry:{listing_id}")
        self.persist_args = {
            "listing_id": listing_id,
            "expected_retry_generation": expected_retry_generation,
            "ttl_seconds": ttl_seconds,
        }
        if self.persist_error is not None:
            raise self.persist_error
        if self.persist_returns_none:
            return None
        return datetime.now(UTC)


class _FakeExpiryUoW:
    def __init__(self, tx: _FakeExpiryTx, *, commit_error: Exception | None = None) -> None:
        self.tx = tx
        self.commit_error = commit_error
        self.tx_count = 0
        self.commit_count = 0
        self.rollback_count = 0
        self.failure_calls: list[dict[str, Any]] = []
        self.deferred_published: list[tuple[UUID, int, int]] = []

    @contextmanager
    def transaction(self):
        self.tx_count += 1
        try:
            yield self.tx
        except Exception:
            self.rollback_count += 1
            raise
        if self.commit_error is not None:
            raise self.commit_error
        self.commit_count += 1

    def record_item_failure(self, **kwargs: Any) -> bool:
        assert self.rollback_count > 0
        self.failure_calls.append(kwargs)
        return True

    def defer_published_listing(
        self,
        *,
        listing_id: UUID,
        expected_retry_generation: int,
        defer_ms: int,
        ttl_seconds: int,
        **observed: Any,
    ) -> bool:
        self.deferred_published.append((listing_id, expected_retry_generation, defer_ms))
        return True


def test_ttl_settings_defaults_valid_bounds_and_invalid_values(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("LISTING_TTL_SECONDS", raising=False)
    assert Settings().listing_ttl_seconds is None

    monkeypatch.setenv("LISTING_TTL_SECONDS", "")
    assert Settings().listing_ttl_seconds is None

    monkeypatch.setenv("LISTING_TTL_SECONDS", "1")
    assert Settings().listing_ttl_seconds == 1

    monkeypatch.setenv("LISTING_TTL_SECONDS", str(MAX_LISTING_TTL_SECONDS))
    assert Settings().listing_ttl_seconds == MAX_LISTING_TTL_SECONDS

    for bad_env in ("0", "-5", str(MAX_LISTING_TTL_SECONDS + 1), "1.5", "abc", " ", " 60 "):
        monkeypatch.setenv("LISTING_TTL_SECONDS", bad_env)
        with pytest.raises(ValidationError):
            Settings()

    monkeypatch.delenv("LISTING_TTL_SECONDS", raising=False)
    for bad_value in (0, -1, MAX_LISTING_TTL_SECONDS + 1, True, False, 1.5, 1.0):
        with pytest.raises(ValidationError):
            Settings(listing_ttl_seconds=bad_value)  # type: ignore[arg-type]


def test_expiry_sql_builders_enforce_locking_clock_projection_and_guards() -> None:
    claim_sql = _compile_pg(build_claim_next_expirable_listing_query(60))
    assert "submission_payload" not in claim_sql
    assert "listings.id, listings.seller_id, listings.retry_generation" in claim_sql
    assert "listings.status =" in claim_sql
    assert "listings.published_at IS NOT NULL" in claim_sql
    assert "listings.expired_at IS NULL" in claim_sql
    assert "listings.processing_blocked_at IS NULL" in claim_sql
    assert "listings.next_attempt_at IS NULL OR listings.next_attempt_at <= now()" in claim_sql
    assert "listings.published_at <= now() - make_interval" in claim_sql
    assert "ORDER BY listings.published_at ASC, listings.id ASC" in claim_sql
    assert "LIMIT" in claim_sql
    assert "FOR UPDATE SKIP LOCKED" in claim_sql

    seller_sql = _compile_pg(build_lock_seller_for_approval_query("s-1002", nowait=True))
    assert "FOR NO KEY UPDATE NOWAIT" in seller_sql

    persist_sql = _compile_pg(
        build_persist_expiry_query(
            listing_id=uuid4(),
            expected_retry_generation=3,
            ttl_seconds=60,
        )
    )
    assert "clock_timestamp()" in persist_sql
    assert "now()" not in persist_sql
    assert "expired_at=clock_timestamp()" in persist_sql
    assert "failure_count=" in persist_sql
    assert "next_attempt_at=" in persist_sql
    assert "last_error_code=" in persist_sql
    assert "last_failed_at=" in persist_sql
    assert "published_at=" not in persist_sql
    assert "automated_outcome=" not in persist_sql
    assert "human_outcome=" not in persist_sql
    assert "listings.retry_generation =" in persist_sql
    assert "listings.published_at IS NOT NULL" in persist_sql
    assert "listings.expired_at IS NULL" in persist_sql
    assert "listings.processing_blocked_at IS NULL" in persist_sql
    assert "listings.published_at <= clock_timestamp() - make_interval" in persist_sql

    defer_sql = _compile_pg(
        build_defer_published_listing_query(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=uuid4(),
            expected_retry_generation=2,
            defer_ms=200,
            ttl_seconds=60,
        )
    )
    assert "make_interval" in defer_sql
    assert "listings.failure_count =" in defer_sql
    assert "listings.published_at IS NOT NULL" in defer_sql
    assert "listings.expired_at IS NULL" in defer_sql
    assert "listings.processing_blocked_at IS NULL" in defer_sql
    assert "listings.retry_generation =" in defer_sql
    assert "listings.published_at <= now() - make_interval" in defer_sql

    with pytest.raises(ValueError, match="positive"):
        build_ttl_due_predicate(0, None)


def test_expire_next_published_happy_path_idle_and_stale_write() -> None:
    idle_uow = _FakeExpiryUoW(_FakeExpiryTx(claimed=None))
    assert (
        AutomatedModerationService(idle_uow).expire_next_published(ttl_seconds=30)
        == ModerationPassResult(status=ModerationPassStatus.IDLE)
    )

    listing_id = uuid4()
    tx = _FakeExpiryTx(
        claimed=ClaimedExpirableListing(
            listing_id=listing_id,
            seller_id="s-1002",
            retry_generation=4,
        )
    )
    uow = _FakeExpiryUoW(tx)
    res = AutomatedModerationService(uow).expire_next_published(ttl_seconds=45)
    assert res == ModerationPassResult(
        status=ModerationPassStatus.PROCESSED,
        listing_id=listing_id,
        listing_status=ListingStatus.EXPIRED,
    )
    assert tx.calls == [
        "claim_expiry:45",
        "lock_seller:s-1002",
        f"persist_expiry:{listing_id}",
    ]
    assert tx.persist_args == {
        "listing_id": listing_id,
        "expected_retry_generation": 4,
        "ttl_seconds": 45,
    }
    assert uow.commit_count == 1
    assert uow.deferred_published == []

    stale_tx = _FakeExpiryTx(
        claimed=ClaimedExpirableListing(
            listing_id=listing_id,
            seller_id="s-1002",
            retry_generation=4,
        ),
        persist_returns_none=True,
    )
    stale_res = AutomatedModerationService(_FakeExpiryUoW(stale_tx)).expire_next_published(
        ttl_seconds=45
    )
    assert stale_res == ModerationPassResult(
        status=ModerationPassStatus.STALE_WRITE,
        listing_id=listing_id,
    )


def test_expire_next_published_contention_item_failure_and_systemic_error_handling() -> None:
    listing_id = uuid4()
    claimed = ClaimedExpirableListing(listing_id=listing_id, seller_id="s-1002", retry_generation=2)

    # Seller lock contention -> rollback + contention deferral (no failure budget consumed).
    cont_uow = _FakeExpiryUoW(
        _FakeExpiryTx(claimed=claimed, lock_error=SellerLockContentionError())
    )
    cont_res = AutomatedModerationService(
        cont_uow, contention_defer_ms=lambda: 180
    ).expire_next_published(ttl_seconds=60)
    assert cont_res == ModerationPassResult(
        status=ModerationPassStatus.DEFERRED_CONTENTION,
        listing_id=listing_id,
        defer_ms=180,
    )
    assert cont_uow.rollback_count == 1
    assert cont_uow.deferred_published == [(listing_id, 2, 180)]

    # Confirmed item-specific failure (ModerationFactError) -> rollback + failure deferral.
    fact_uow = _FakeExpiryUoW(
        _FakeExpiryTx(claimed=claimed, lock_error=ModerationFactError("missing seller"))
    )
    fact_res = AutomatedModerationService(fact_uow).expire_next_published(
        ttl_seconds=60
    )
    assert fact_res == ModerationPassResult(
        status=ModerationPassStatus.DEFERRED_FAILURE,
        listing_id=listing_id,
        defer_ms=1000,
    )
    assert fact_uow.rollback_count == 1
    assert fact_uow.deferred_published == []
    assert fact_uow.failure_calls[0]["phase"] is ListingStatus.PUBLISHED

    # Systemic DB errors and unexpected post-claim errors propagate without deferring.
    for exc_type in (DatabaseUnavailableError, DatabaseInternalError, RuntimeError):
        err_uow = _FakeExpiryUoW(_FakeExpiryTx(claimed=claimed, persist_error=exc_type()))
        with pytest.raises(exc_type):
            AutomatedModerationService(err_uow).expire_next_published(ttl_seconds=60)
        assert err_uow.rollback_count == 1
        assert err_uow.deferred_published == []

    # Ambiguous commit error propagates without deferring.
    commit_uow = _FakeExpiryUoW(
        _FakeExpiryTx(claimed=claimed),
        commit_error=DatabaseUnavailableError(),
    )
    with pytest.raises(DatabaseUnavailableError):
        AutomatedModerationService(commit_uow).expire_next_published(ttl_seconds=60)
    assert commit_uow.deferred_published == []


def test_worker_pool_skips_expiry_when_disabled_and_cycles_fairly_when_enabled() -> None:
    events: list[str] = []
    done = threading.Event()

    class _CycleService:
        def recover_next_auto_approved(self) -> PublicationPassResult:
            events.append("recover")
            return PublicationPassResult(status=PublicationPassStatus.IDLE)

        def process_next_pending(self) -> ModerationPassResult:
            events.append("pending")
            if len(events) >= 4:
                done.set()
            return ModerationPassResult(status=ModerationPassStatus.IDLE)

        def expire_next_published(self, *, ttl_seconds: int) -> ModerationPassResult:
            events.append(f"expire:{ttl_seconds}")
            return ModerationPassResult(status=ModerationPassStatus.IDLE)

    # Disabled TTL: expire_next_published is never called.
    disabled_pool = ModerationWorkerPool(
        _CycleService(),  # type: ignore[arg-type]
        concurrency=1,
        poll_interval_ms=10,
        listing_ttl_seconds=None,
    )
    disabled_pool.start()
    try:
        assert done.wait(timeout=2.0)
    finally:
        assert disabled_pool.stop(timeout=2.0) is True
    assert all(not e.startswith("expire") for e in events)

    # Enabled TTL: recover -> pending -> expire each cycle without starving any pass.
    events.clear()
    enabled_done = threading.Event()

    class _BusyCycleService:
        def recover_next_auto_approved(self) -> PublicationPassResult:
            events.append("recover")
            return PublicationPassResult(
                status=PublicationPassStatus.PUBLISHED,
                listing_id=uuid4(),
                published_at=datetime.now(UTC),
            )

        def process_next_pending(self) -> ModerationPassResult:
            events.append("pending")
            return ModerationPassResult(
                status=ModerationPassStatus.PROCESSED,
                listing_id=uuid4(),
                listing_status=ListingStatus.PUBLISHED,
            )

        def expire_next_published(self, *, ttl_seconds: int) -> ModerationPassResult:
            events.append(f"expire:{ttl_seconds}")
            if len(events) >= 6:
                enabled_done.set()
            return ModerationPassResult(
                status=ModerationPassStatus.PROCESSED,
                listing_id=uuid4(),
                listing_status=ListingStatus.EXPIRED,
            )

    enabled_pool = ModerationWorkerPool(
        _BusyCycleService(),  # type: ignore[arg-type]
        concurrency=1,
        poll_interval_ms=500,
        listing_ttl_seconds=30,
    )
    enabled_pool.start()
    try:
        assert enabled_done.wait(timeout=2.0)
    finally:
        assert enabled_pool.stop(timeout=2.0) is True
    assert events[:6] == ["recover", "pending", "expire:30", "recover", "pending", "expire:30"]


def test_worker_pool_expiry_validation_stop_boundary_and_build_wiring() -> None:
    with pytest.raises(ValueError, match="positive"):
        ModerationWorkerPool(
            object(),  # type: ignore[arg-type]
            listing_ttl_seconds=0,
        )

    settings = Settings(listing_ttl_seconds=120)
    pool, engine = build_worker_pool(settings)
    try:
        assert pool._listing_ttl_seconds == 120
    finally:
        engine.dispose()

    in_pending = threading.Event()
    release = threading.Event()
    expiry_called = False

    class _StopDuringPendingService:
        def recover_next_auto_approved(self) -> PublicationPassResult:
            return PublicationPassResult(status=PublicationPassStatus.IDLE)

        def process_next_pending(self) -> ModerationPassResult:
            in_pending.set()
            assert release.wait(timeout=2.0)
            return ModerationPassResult(status=ModerationPassStatus.IDLE)

        def expire_next_published(self, *, ttl_seconds: int) -> ModerationPassResult:
            nonlocal expiry_called
            expiry_called = True
            return ModerationPassResult(status=ModerationPassStatus.IDLE)

    stop_pool = ModerationWorkerPool(
        _StopDuringPendingService(),  # type: ignore[arg-type]
        concurrency=1,
        poll_interval_ms=10,
        listing_ttl_seconds=30,
    )
    stop_pool.start()
    try:
        assert in_pending.wait(timeout=2.0)
        stop_pool.request_stop()
        release.set()
        assert stop_pool.join(timeout=2.0) is True
    finally:
        release.set()
        stop_pool.stop(timeout=2.0)
    assert expiry_called is False


def test_worker_pool_backs_off_on_systemic_expiry_error_but_not_item_deferral() -> None:
    events: list[str] = []
    done = threading.Event()
    expiry_attempts = 0

    class _MixedExpiryErrorService:
        def recover_next_auto_approved(self) -> PublicationPassResult:
            events.append("recover")
            return PublicationPassResult(status=PublicationPassStatus.IDLE)

        def process_next_pending(self) -> ModerationPassResult:
            events.append("pending")
            return ModerationPassResult(status=ModerationPassStatus.IDLE)

        def expire_next_published(self, *, ttl_seconds: int) -> ModerationPassResult:
            nonlocal expiry_attempts
            expiry_attempts += 1
            if expiry_attempts == 1:
                events.append("expire_deferred_failure")
                return ModerationPassResult(
                    status=ModerationPassStatus.DEFERRED_FAILURE,
                    listing_id=uuid4(),
                    defer_ms=1000,
                )
            if expiry_attempts == 2:
                events.append("expire_db_unavailable")
                raise DatabaseUnavailableError()
            events.append("expire_idle")
            done.set()
            return ModerationPassResult(status=ModerationPassStatus.IDLE)

    start = time.monotonic()
    pool = ModerationWorkerPool(
        _MixedExpiryErrorService(),  # type: ignore[arg-type]
        concurrency=1,
        poll_interval_ms=10,
        error_backoff_ms=40,
        max_error_backoff_ms=40,
        listing_ttl_seconds=60,
    )
    pool.start()
    try:
        assert done.wait(timeout=2.0)
    finally:
        assert pool.stop(timeout=2.0) is True

    assert time.monotonic() - start >= 0.035
    assert events[:9] == [
        "recover",
        "pending",
        "expire_deferred_failure",
        "recover",
        "pending",
        "expire_db_unavailable",
        "recover",
        "pending",
        "expire_idle",
    ]
