from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, select, text, update
from sqlalchemy.exc import OperationalError

from listing_moderation.adapters.inbound.cli.bootstrap import run_bootstrap
from listing_moderation.adapters.inbound.http.app import create_app
from listing_moderation.adapters.inbound.worker import ModerationWorkerPool
from listing_moderation.adapters.outbound.postgres.listings import (
    get_listing_by_id,
    insert_listing,
)
from listing_moderation.adapters.outbound.postgres.moderation import (
    PostgresAutomatedModerationTransaction,
    PostgresAutomatedModerationUnitOfWork,
    PostgresHumanModerationUnitOfWork,
)
from listing_moderation.adapters.outbound.postgres.schema import listings_table, sellers_table
from listing_moderation.application.errors import DatabaseUnavailableError
from listing_moderation.application.moderation import (
    AutomatedModerationService,
    DuplicateActiveListingError,
    HumanModerationService,
    ModerationPassStatus,
    ResolveHumanDecisionCommand,
)
from listing_moderation.config import Settings
from listing_moderation.domain.listings import (
    AutomatedOutcome,
    HumanOutcome,
    ListingStatus,
)

pytestmark = pytest.mark.integration

_AUTO_APPROVED_REASONS = [
    {
        "rule_id": "DEFAULT",
        "message": "No applicable rejection or escalation rule was triggered.",
    }
]
_ESCALATED_REASONS = [
    {
        "rule_id": "R5",
        "message": "Seller 's-1004' is unverified and requires human review",
        "detail": {"seller_id": "s-1004", "verified": False},
    }
]
_HUMAN_APPROVED_REASONS = [
    {
        "rule_id": "HUMAN",
        "message": "Approved by human moderator.",
        "detail": {"moderator_id": "mod-1", "note": "verified manually"},
    }
]


def _bootstrap(database_url: str, seed_dir: Path, alembic_ini_path: Path) -> Settings:
    settings = Settings(
        database_url=database_url,
        seed_dir=seed_dir,
        alembic_ini_path=alembic_ini_path,
        db_connect_timeout_seconds=3,
        readiness_statement_timeout_ms=2000,
    )
    run_bootstrap(settings)
    return settings


def _db_now(engine: Engine) -> datetime:
    with engine.connect() as conn:
        return conn.execute(text("SELECT clock_timestamp()")).scalar_one()


def _load(engine: Engine, listing_id: UUID):
    with engine.connect() as conn:
        record = get_listing_by_id(conn, listing_id)
    assert record is not None
    return record


def _seed_published(
    engine: Engine,
    *,
    listing_id: UUID | None = None,
    seller_id: str = "s-1002",
    category_id: str = "c-phones",
    title: str = "iPhone 15 128GB",
    description: str = "Clean phone",
    price_vnd: int = 6_000_000,
    published_at: datetime,
    human_published: bool = False,
    **extra: Any,
) -> UUID:
    lid = listing_id or uuid4()
    created_at = extra.pop("created_at", published_at - timedelta(seconds=20))
    with engine.begin() as conn:
        if human_published:
            insert_listing(
                conn,
                listing_id=lid,
                seller_id=seller_id,
                category_id=category_id,
                title=title,
                description=description,
                price_vnd=price_vnd,
                status=ListingStatus.PUBLISHED,
                created_at=created_at,
                automated_outcome=AutomatedOutcome.ESCALATED,
                automated_reasons=_ESCALATED_REASONS,
                automated_decided_at=published_at - timedelta(seconds=10),
                human_outcome=HumanOutcome.APPROVED,
                human_reasons=_HUMAN_APPROVED_REASONS,
                human_decided_at=published_at,
                published_at=published_at,
                **extra,
            )
        else:
            insert_listing(
                conn,
                listing_id=lid,
                seller_id=seller_id,
                category_id=category_id,
                title=title,
                description=description,
                price_vnd=price_vnd,
                status=ListingStatus.PUBLISHED,
                created_at=created_at,
                automated_outcome=AutomatedOutcome.APPROVED,
                automated_reasons=_AUTO_APPROVED_REASONS,
                automated_decided_at=published_at - timedelta(seconds=5),
                published_at=published_at,
                **extra,
            )
    return lid


def _wait_until_waiting_lock(engine: Engine, *, query_pattern: str, timeout: float = 5.0) -> None:
    deadline = time.monotonic() + timeout
    query = text(
        "SELECT 1 FROM pg_stat_activity "
        "WHERE datname = current_database() "
        "AND pid <> pg_backend_pid() "
        "AND state = 'active' "
        "AND wait_event_type = 'Lock' "
        "AND wait_event IN ('transactionid', 'tuple') "
        "AND query ILIKE :query_pattern "
        "LIMIT 1"
    )
    while time.monotonic() < deadline:
        with engine.connect() as conn:
            if (
                conn.execute(query, {"query_pattern": query_pattern}).scalar_one_or_none()
                is not None
            ):
                return
        time.sleep(0.01)
    raise AssertionError(f"Timed out waiting for blocked row lock matching {query_pattern!r}")


# ---------------------------------------------------------------------------
# 1. Boundaries, deterministic ordering, auto/human published, preservation
# ---------------------------------------------------------------------------


def test_expiry_boundaries_ordering_both_publication_paths_and_immutability(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = _db_now(clean_db_engine)
    ttl = 60

    # Deterministic tie-breaking at equal published_at using explicit ordered UUIDs.
    id_low = UUID("00000000-0000-4000-8000-000000000001")
    id_high = UUID("00000000-0000-4000-8000-000000000002")
    tied_published_at = now - timedelta(seconds=ttl + 30)

    # Automated-published (includes banned keyword to prove rules are NOT re-run) + failure meta.
    auto_id = _seed_published(
        clean_db_engine,
        listing_id=id_low,
        seller_id="s-1002",
        title="Replica watch published before keyword update",
        published_at=tied_published_at,
        human_published=False,
        idempotency_key="m42-auto-key",
        submission_payload={"title": "Replica watch published before keyword update", "extra": 1},
        failure_count=3,
        next_attempt_at=now - timedelta(seconds=1),
        last_error_code="old_err",
        last_failed_at=now - timedelta(seconds=5),
    )
    # Human-published with same published_at but higher UUID.
    human_id = _seed_published(
        clean_db_engine,
        listing_id=id_high,
        seller_id="s-1004",
        title="Human approved phone",
        published_at=tied_published_at,
        human_published=True,
        idempotency_key="m42-human-key",
        submission_payload={"title": "Human approved phone"},
    )
    # Exactly at the TTL boundary (published_at <= clock - ttl -> eligible).
    boundary_id = _seed_published(
        clean_db_engine,
        seller_id="s-1003",
        title="Exact boundary phone",
        published_at=now - timedelta(seconds=ttl),
    )
    # Before the TTL boundary (published_at > clock - ttl -> NOT eligible).
    fresh_id = _seed_published(
        clean_db_engine,
        seller_id="s-1001",
        title="Fresh phone",
        published_at=now - timedelta(seconds=ttl - 15),
    )

    before_auto = _load(clean_db_engine, auto_id)
    before_human = _load(clean_db_engine, human_id)

    service = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(clean_db_engine))

    # Pass 1: oldest published_at + lowest UUID (auto_id).
    r1 = service.expire_next_published(ttl_seconds=ttl)
    assert r1.status is ModerationPassStatus.PROCESSED
    assert r1.listing_id == auto_id
    assert r1.listing_status is ListingStatus.EXPIRED

    # Pass 2: same published_at + higher UUID (human_id).
    r2 = service.expire_next_published(ttl_seconds=ttl)
    assert r2.status is ModerationPassStatus.PROCESSED
    assert r2.listing_id == human_id
    assert r2.listing_status is ListingStatus.EXPIRED

    # Pass 3: exact boundary row (boundary_id).
    r3 = service.expire_next_published(ttl_seconds=ttl)
    assert r3.status is ModerationPassStatus.PROCESSED
    assert r3.listing_id == boundary_id
    assert r3.listing_status is ListingStatus.EXPIRED

    # Pass 4: fresh_id is still before boundary -> IDLE.
    r4 = service.expire_next_published(ttl_seconds=ttl)
    assert r4.status is ModerationPassStatus.IDLE

    after_auto = _load(clean_db_engine, auto_id)
    assert after_auto.status is ListingStatus.EXPIRED
    assert after_auto.expired_at is not None
    assert after_auto.expired_at >= after_auto.published_at + timedelta(seconds=ttl)
    assert after_auto.published_at == before_auto.published_at
    assert after_auto.automated_outcome == before_auto.automated_outcome
    assert after_auto.automated_reasons == before_auto.automated_reasons
    assert after_auto.automated_decided_at == before_auto.automated_decided_at
    assert after_auto.human_outcome is None
    assert after_auto.submission_payload == before_auto.submission_payload
    assert after_auto.idempotency_key == before_auto.idempotency_key
    assert after_auto.failure_count == 0
    assert after_auto.next_attempt_at is None
    assert after_auto.last_error_code is None
    assert after_auto.last_failed_at is None

    after_human = _load(clean_db_engine, human_id)
    assert after_human.status is ListingStatus.EXPIRED
    assert after_human.expired_at is not None
    assert after_human.published_at == before_human.published_at
    assert after_human.automated_outcome == before_human.automated_outcome
    assert after_human.automated_reasons == before_human.automated_reasons
    assert after_human.automated_decided_at == before_human.automated_decided_at
    assert after_human.human_outcome == before_human.human_outcome
    assert after_human.human_reasons == before_human.human_reasons
    assert after_human.human_decided_at == before_human.human_decided_at
    assert after_human.submission_payload == before_human.submission_payload
    assert after_human.idempotency_key == before_human.idempotency_key

    assert _load(clean_db_engine, fresh_id).status is ListingStatus.PUBLISHED

    # Repeated expiry attempts must not overwrite expired_at.
    original_expired_at = after_auto.expired_at
    time.sleep(0.02)
    with clean_db_engine.begin() as conn:
        assert (
            PostgresAutomatedModerationTransaction(conn).persist_expiry(
                listing_id=auto_id,
                expected_retry_generation=after_auto.retry_generation,
                ttl_seconds=1,
            )
            is None
        )
    assert _load(clean_db_engine, auto_id).expired_at == original_expired_at


# ---------------------------------------------------------------------------
# 2. Retroactive TTL changes (enable, shorten, extend, disable) & no reopen
# ---------------------------------------------------------------------------


def test_retroactive_ttl_changes_and_expired_listings_never_reopen(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = _db_now(clean_db_engine)

    older_id = _seed_published(
        clean_db_engine,
        seller_id="s-1002",
        title="Published 90s ago",
        published_at=now - timedelta(seconds=90),
    )
    newer_id = _seed_published(
        clean_db_engine,
        seller_id="s-1003",
        title="Published 40s ago",
        published_at=now - timedelta(seconds=40),
    )

    service = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(clean_db_engine))

    # Enable TTL=300s: neither listing is due yet.
    assert service.expire_next_published(ttl_seconds=300).status is ModerationPassStatus.IDLE

    # Shorten TTL=60s retroactively: older_id expires, newer_id remains published.
    r1 = service.expire_next_published(ttl_seconds=60)
    assert r1.status is ModerationPassStatus.PROCESSED
    assert r1.listing_id == older_id
    assert service.expire_next_published(ttl_seconds=60).status is ModerationPassStatus.IDLE

    expired_snapshot = _load(clean_db_engine, older_id)
    assert expired_snapshot.status is ListingStatus.EXPIRED
    assert expired_snapshot.expired_at is not None

    # Extend TTL=3600s: newer_id stays published, and older_id NEVER reopens.
    assert service.expire_next_published(ttl_seconds=3600).status is ModerationPassStatus.IDLE
    assert _load(clean_db_engine, older_id) == expired_snapshot
    assert _load(clean_db_engine, newer_id).status is ListingStatus.PUBLISHED

    # Disable TTL in worker pool: neither listing changes.
    pool = ModerationWorkerPool(
        service,
        concurrency=1,
        poll_interval_ms=10,
        listing_ttl_seconds=None,
    )
    pool.start()
    try:
        time.sleep(0.05)
    finally:
        assert pool.stop(timeout=2.0) is True

    assert _load(clean_db_engine, older_id) == expired_snapshot
    assert _load(clean_db_engine, newer_id).status is ListingStatus.PUBLISHED


# ---------------------------------------------------------------------------
# 3. Protection of non-published, blocked, deferred, and stale-generation rows
# ---------------------------------------------------------------------------


def test_non_published_blocked_deferred_and_stale_generation_rows_are_protected(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = _db_now(clean_db_engine)
    past = now - timedelta(minutes=10)

    # Non-published statuses.
    with clean_db_engine.begin() as conn:
        pending_id = uuid4()
        insert_listing(
            conn,
            listing_id=pending_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Pending item",
            description="desc",
            price_vnd=6_000_000,
            status=ListingStatus.PENDING,
            created_at=past,
        )
        auto_approved_id = uuid4()
        insert_listing(
            conn,
            listing_id=auto_approved_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Auto approved item",
            description="desc",
            price_vnd=6_000_000,
            status=ListingStatus.AUTO_APPROVED,
            created_at=past,
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=_AUTO_APPROVED_REASONS,
            automated_decided_at=past,
        )
        needs_human_id = uuid4()
        insert_listing(
            conn,
            listing_id=needs_human_id,
            seller_id="s-1004",
            category_id="c-phones",
            title="Needs human item",
            description="desc",
            price_vnd=6_000_000,
            status=ListingStatus.NEEDS_HUMAN,
            created_at=past,
            automated_outcome=AutomatedOutcome.ESCALATED,
            automated_reasons=_ESCALATED_REASONS,
            automated_decided_at=past,
        )

    # Blocked published listing.
    blocked_id = _seed_published(
        clean_db_engine,
        seller_id="s-1002",
        title="Blocked published",
        published_at=past,
        processing_blocked_at=now - timedelta(seconds=30),
    )
    # Future-deferred published listing.
    future_attempt = now + timedelta(minutes=5)
    deferred_id = _seed_published(
        clean_db_engine,
        seller_id="s-1003",
        title="Deferred published",
        published_at=past,
        next_attempt_at=future_attempt,
    )
    # Eligible published listing with retry_generation=5.
    eligible_id = _seed_published(
        clean_db_engine,
        seller_id="s-1001",
        title="Eligible with gen 5",
        published_at=past,
        retry_generation=5,
    )

    uow = PostgresAutomatedModerationUnitOfWork(clean_db_engine)
    service = AutomatedModerationService(uow)

    # Stale retry_generation cannot expire or defer eligible_id.
    with clean_db_engine.begin() as conn:
        tx = PostgresAutomatedModerationTransaction(conn)
        assert (
            tx.persist_expiry(listing_id=eligible_id, expected_retry_generation=4, ttl_seconds=60)
            is None
        )
        assert (
            tx.persist_expiry(listing_id=blocked_id, expected_retry_generation=0, ttl_seconds=60)
            is None
        )
        assert (
            tx.persist_expiry(listing_id=deferred_id, expected_retry_generation=0, ttl_seconds=60)
            is None
        )

    assert (
        uow.defer_published_listing(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=eligible_id, expected_retry_generation=4, defer_ms=500, ttl_seconds=60
        )
        is False
    )
    assert (
        uow.defer_published_listing(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=eligible_id, expected_retry_generation=5, defer_ms=500, ttl_seconds=3600
        )
        is False
    )
    assert (
        uow.defer_published_listing(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=blocked_id, expected_retry_generation=0, defer_ms=500, ttl_seconds=60
        )
        is False
    )
    assert (
        uow.defer_published_listing(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=deferred_id, expected_retry_generation=0, defer_ms=500, ttl_seconds=60
        )
        is False
    )
    assert _load(clean_db_engine, deferred_id).next_attempt_at == future_attempt

    # Only eligible_id is claimed and expired; blocked, deferred, and non-published stay untouched.
    res = service.expire_next_published(ttl_seconds=60)
    assert res.status is ModerationPassStatus.PROCESSED
    assert res.listing_id == eligible_id
    assert service.expire_next_published(ttl_seconds=60).status is ModerationPassStatus.IDLE

    assert _load(clean_db_engine, pending_id).status is ListingStatus.PENDING
    assert _load(clean_db_engine, auto_approved_id).status is ListingStatus.AUTO_APPROVED
    assert _load(clean_db_engine, needs_human_id).status is ListingStatus.NEEDS_HUMAN
    assert _load(clean_db_engine, blocked_id).status is ListingStatus.PUBLISHED
    assert _load(clean_db_engine, deferred_id).status is ListingStatus.PUBLISHED


# ---------------------------------------------------------------------------
# 4. Concurrent expiry attempts commit at most one transition
# ---------------------------------------------------------------------------


def test_concurrent_expiry_attempts_commit_at_most_one_transition(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = _db_now(clean_db_engine)
    listing_id = _seed_published(
        clean_db_engine,
        seller_id="s-1002",
        title="Concurrent expiry target",
        published_at=now - timedelta(seconds=120),
    )

    claimed_event = threading.Event()
    release_event = threading.Event()

    class _PausedExpiryUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_claim = tx.claim_next_expirable_listing

                def _paused_claim(*, ttl_seconds: int):
                    claimed = orig_claim(ttl_seconds=ttl_seconds)
                    if claimed is not None:
                        claimed_event.set()
                        assert release_event.wait(timeout=5.0)
                    return claimed

                tx.claim_next_expirable_listing = _paused_claim  # type: ignore[method-assign]
                yield tx

    svc_first = AutomatedModerationService(_PausedExpiryUoW(clean_db_engine))
    svc_second = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(clean_db_engine))

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(svc_first.expire_next_published, ttl_seconds=60)
        assert claimed_event.wait(timeout=5.0)
        # While worker 1 holds FOR UPDATE SKIP LOCKED on the row, worker 2 skips it cleanly.
        r2 = svc_second.expire_next_published(ttl_seconds=60)
        release_event.set()
        r1 = f1.result(timeout=5.0)

    assert r1.status is ModerationPassStatus.PROCESSED
    assert r1.listing_id == listing_id
    assert r2.status is ModerationPassStatus.IDLE

    final = _load(clean_db_engine, listing_id)
    assert final.status is ListingStatus.EXPIRED
    assert final.expired_at is not None


# ---------------------------------------------------------------------------
# 5. Expiry vs approval under shared seller lock & active duplicate consistency
# ---------------------------------------------------------------------------


def test_active_duplicate_protection_before_and_after_committed_expiry(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = _db_now(clean_db_engine)
    ttl = 60

    # Published listing past its TTL deadline, NOT YET EXPIRED in DB.
    original_id = _seed_published(
        clean_db_engine,
        seller_id="s-1002",
        title="MacBook Air M3",
        description="Sealed box",
        price_vnd=6_000_000,
        published_at=now - timedelta(seconds=ttl + 60),
    )
    # Escalated duplicate waiting for human approval.
    human_dup_id = uuid4()
    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=human_dup_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="macbook   air m3",
            description="sealed box",
            price_vnd=6_000_000,
            status=ListingStatus.NEEDS_HUMAN,
            automated_outcome=AutomatedOutcome.ESCALATED,
            automated_reasons=_ESCALATED_REASONS,
            automated_decided_at=now - timedelta(seconds=10),
        )
    # Pending duplicate waiting for automated moderation.
    pending_dup_before_id = uuid4()
    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=pending_dup_before_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="MacBook Air M3",
            description="Sealed box",
            price_vnd=6_000_000,
            status=ListingStatus.PENDING,
        )

    auto_svc = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(clean_db_engine))
    human_svc = HumanModerationService(PostgresHumanModerationUnitOfWork(clean_db_engine))

    # Before expiry commits, even though TTL has elapsed, original_id is STILL an active duplicate.
    auto_before = auto_svc.process_next_pending()
    assert auto_before.status is ModerationPassStatus.PROCESSED
    assert auto_before.listing_id == pending_dup_before_id
    assert auto_before.listing_status is ListingStatus.AUTO_REJECTED
    assert _load(clean_db_engine, pending_dup_before_id).automated_reasons[0]["rule_id"] == "R3"

    with pytest.raises(DuplicateActiveListingError):
        human_svc.resolve(
            ResolveHumanDecisionCommand(
                listing_id=human_dup_id,
                outcome=HumanOutcome.APPROVED,
                moderator_id="mod-before-expiry",
            )
        )
    assert _load(clean_db_engine, human_dup_id).status is ListingStatus.NEEDS_HUMAN

    # Now commit expiry of original_id.
    exp_res = auto_svc.expire_next_published(ttl_seconds=ttl)
    assert exp_res.status is ModerationPassStatus.PROCESSED
    assert exp_res.listing_id == original_id
    assert _load(clean_db_engine, original_id).status is ListingStatus.EXPIRED

    # After committed expiry, human approval of the identical listing succeeds!
    approved_view = human_svc.resolve(
        ResolveHumanDecisionCommand(
            listing_id=human_dup_id,
            outcome=HumanOutcome.APPROVED,
            moderator_id="mod-after-expiry",
        )
    )
    assert approved_view.status is ListingStatus.PUBLISHED

    # Also test automated approval after committed expiry on a fresh seller/title.
    auto_orig_id = _seed_published(
        clean_db_engine,
        seller_id="s-1003",
        title="Galaxy S24",
        description="Mint condition",
        price_vnd=6_000_000,
        published_at=now - timedelta(seconds=ttl + 60),
    )
    assert auto_svc.expire_next_published(ttl_seconds=ttl).listing_id == auto_orig_id

    pending_after_id = uuid4()
    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=pending_after_id,
            seller_id="s-1003",
            category_id="c-phones",
            title="Galaxy S24",
            description="Mint condition",
            price_vnd=6_000_000,
            status=ListingStatus.PENDING,
        )
    auto_after = auto_svc.process_next_pending()
    assert auto_after.status is ModerationPassStatus.PROCESSED
    assert auto_after.listing_id == pending_after_id
    assert auto_after.listing_status is ListingStatus.PUBLISHED


def test_expiry_vs_human_approval_and_seller_lock_contention_under_shared_seller_lock(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = _db_now(clean_db_engine)
    ttl = 60

    # (a) Expiry acquires target + seller lock first; human approval blocks on seller lock,
    #     then observes committed expiry and publishes cleanly.
    orig_id = _seed_published(
        clean_db_engine,
        seller_id="s-1002",
        title="Race Phone A",
        description="Same item",
        price_vnd=6_000_000,
        published_at=now - timedelta(seconds=ttl + 60),
    )
    human_dup_id = uuid4()
    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=human_dup_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Race Phone A",
            description="Same item",
            price_vnd=6_000_000,
            status=ListingStatus.NEEDS_HUMAN,
            automated_outcome=AutomatedOutcome.ESCALATED,
            automated_reasons=_ESCALATED_REASONS,
            automated_decided_at=now - timedelta(seconds=10),
        )

    seller_locked = threading.Event()
    release_expiry = threading.Event()

    class _HoldingSellerExpiryUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_lock = tx.lock_seller

                def _paused_lock(seller_id: str) -> None:
                    orig_lock(seller_id)
                    seller_locked.set()
                    assert release_expiry.wait(timeout=5.0)

                tx.lock_seller = _paused_lock  # type: ignore[method-assign]
                yield tx

    expiry_svc = AutomatedModerationService(_HoldingSellerExpiryUoW(clean_db_engine))
    human_svc = HumanModerationService(PostgresHumanModerationUnitOfWork(clean_db_engine))

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_exp = pool.submit(expiry_svc.expire_next_published, ttl_seconds=ttl)
        assert seller_locked.wait(timeout=5.0)

        f_hum = pool.submit(
            human_svc.resolve,
            ResolveHumanDecisionCommand(
                listing_id=human_dup_id,
                outcome=HumanOutcome.APPROVED,
                moderator_id="mod-race",
            ),
        )
        _wait_until_waiting_lock(clean_db_engine, query_pattern="%FROM sellers%FOR NO KEY UPDATE%")
        release_expiry.set()

        r_exp = f_exp.result(timeout=5.0)
        r_hum = f_hum.result(timeout=5.0)

    assert r_exp.status is ModerationPassStatus.PROCESSED
    assert r_exp.listing_id == orig_id
    assert r_hum.status is ListingStatus.PUBLISHED
    assert _load(clean_db_engine, orig_id).status is ListingStatus.EXPIRED

    # (b) External seller lock held (e.g. concurrent approval): expiry hits NOWAIT contention,
    #     rolls back, defers next_attempt_at without consuming failure_count.
    contended_id = _seed_published(
        clean_db_engine,
        seller_id="s-1003",
        title="Contended Phone",
        published_at=now - timedelta(seconds=ttl + 60),
    )
    plain_svc = AutomatedModerationService(
        PostgresAutomatedModerationUnitOfWork(clean_db_engine),
        contention_defer_ms=lambda: 200,
    )
    with clean_db_engine.begin() as holder_conn:
        holder_conn.execute(
            select(sellers_table.c.id)
            .where(sellers_table.c.id == "s-1003")
            .with_for_update(key_share=True)
        ).one()
        cont_res = plain_svc.expire_next_published(ttl_seconds=ttl)

    assert cont_res.status is ModerationPassStatus.DEFERRED_CONTENTION
    assert cont_res.listing_id == contended_id
    assert cont_res.defer_ms == 200

    contended_after = _load(clean_db_engine, contended_id)
    assert contended_after.status is ListingStatus.PUBLISHED
    assert contended_after.expired_at is None
    assert contended_after.failure_count == 0
    assert contended_after.next_attempt_at is not None


# ---------------------------------------------------------------------------
# 6. Rollback, ambiguous commit safety, GETs, and keyed submission replay
# ---------------------------------------------------------------------------


def test_rollback_ambiguous_commit_and_http_get_and_replay_after_expiry(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = _bootstrap(database_url, seed_dir, alembic_ini_path)
    app = create_app(settings=settings)

    payload = {
        "seller_id": "s-1002",
        "category_id": "c-phones",
        "title": "Pixel 9 Pro",
        "description": "Clean unlocked device",
        "price_vnd": 6_000_000,
    }
    with TestClient(app) as client:
        sub = client.post(
            "/v1/listings",
            json=payload,
            headers={"Idempotency-Key": "m42-replay-expired-key"},
        )
        assert sub.status_code == 202
        listing_id = UUID(sub.json()["id"])

    service = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(clean_db_engine))
    mod_res = service.process_next_pending()
    assert mod_res.listing_status is ListingStatus.PUBLISHED

    # Backdate published_at deterministically in PostgreSQL so it is past TTL.
    with clean_db_engine.begin() as conn:
        conn.execute(
            update(listings_table)
            .where(listings_table.c.id == listing_id)
            .values(published_at=text("clock_timestamp() - interval '120 seconds'"))
        )
    published_snapshot = _load(clean_db_engine, listing_id)

    # (a) Confirmed pre-commit rollback leaves row published.
    class _RollbackAfterUpdateUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_persist = tx.persist_expiry

                def _fail_after_update(**kwargs: Any):
                    assert orig_persist(**kwargs) is not None
                    raise OperationalError("COMMIT", {}, Exception("simulated pre-commit drop"))

                tx.persist_expiry = _fail_after_update  # type: ignore[method-assign]
                yield tx

    with pytest.raises(DatabaseUnavailableError):
        AutomatedModerationService(_RollbackAfterUpdateUoW(clean_db_engine)).expire_next_published(
            ttl_seconds=60
        )
    assert _load(clean_db_engine, listing_id) == published_snapshot

    # (b) Ambiguous commit: PG commits, ack drops -> DatabaseUnavailableError (no defer),
    #     persisted state converges safely to expired on subsequent passes.
    class _AmbiguousCommitUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                yield tx
            raise DatabaseUnavailableError()

    with pytest.raises(DatabaseUnavailableError):
        AutomatedModerationService(_AmbiguousCommitUoW(clean_db_engine)).expire_next_published(
            ttl_seconds=60
        )
    expired_snapshot = _load(clean_db_engine, listing_id)
    assert expired_snapshot.status is ListingStatus.EXPIRED
    assert expired_snapshot.expired_at is not None
    assert expired_snapshot.next_attempt_at is None

    # Subsequent pass sees IDLE and does not alter expired_at.
    assert service.expire_next_published(ttl_seconds=60).status is ModerationPassStatus.IDLE
    assert _load(clean_db_engine, listing_id).expired_at == expired_snapshot.expired_at

    # (c) GET detail, GET list?status=expired, and keyed replay return expired with intact decision.
    with TestClient(app) as client:
        detail = client.get(f"/v1/listings/{listing_id}")
        assert detail.status_code == 200
        detail_body = detail.json()
        assert detail_body["status"] == "expired"
        assert detail_body["decision"]["outcome"] == "approved"
        assert detail_body["decision"]["reasons"] == published_snapshot.automated_reasons
        assert detail_body["decided_at"] is not None

        filtered = client.get("/v1/listings", params={"status": "expired"})
        assert filtered.status_code == 200
        assert [item["id"] for item in filtered.json()["items"]] == [str(listing_id)]

        replay = client.post(
            "/v1/listings",
            json=payload,
            headers={"Idempotency-Key": "m42-replay-expired-key"},
        )
        assert replay.status_code == 200
        assert replay.json() == {"id": str(listing_id), "status": "expired"}

    assert _load(clean_db_engine, listing_id) == expired_snapshot


# ---------------------------------------------------------------------------
# 7. Mixed workload progress in ModerationWorkerPool
# ---------------------------------------------------------------------------


def test_worker_pool_makes_progress_across_recovery_pending_and_expiry(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = _db_now(clean_db_engine)

    # 1. auto_approved listing for recovery.
    recover_id = uuid4()
    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=recover_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Recover me",
            description="desc",
            price_vnd=6_000_000,
            status=ListingStatus.AUTO_APPROVED,
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=_AUTO_APPROVED_REASONS,
            automated_decided_at=now - timedelta(seconds=20),
        )
    # 2. pending listing for moderation + immediate publication.
    pending_id = uuid4()
    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=pending_id,
            seller_id="s-1003",
            category_id="c-phones",
            title="Moderate me",
            description="desc",
            price_vnd=6_000_000,
            status=ListingStatus.PENDING,
        )
    # 3. blocked older published listing (must not block healthy expiry behind it).
    blocked_pub_id = _seed_published(
        clean_db_engine,
        seller_id="s-1001",
        title="Blocked older published",
        published_at=now - timedelta(seconds=300),
        processing_blocked_at=now - timedelta(seconds=10),
    )
    # 4. healthy eligible published listing for expiry.
    expire_id = _seed_published(
        clean_db_engine,
        seller_id="s-1001",
        title="Expire me",
        published_at=now - timedelta(seconds=120),
    )

    service = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(clean_db_engine))
    pool = ModerationWorkerPool(
        service,
        concurrency=2,
        poll_interval_ms=20,
        listing_ttl_seconds=60,
    )
    pool.start()
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            s_rec = _load(clean_db_engine, recover_id).status
            s_pen = _load(clean_db_engine, pending_id).status
            s_exp = _load(clean_db_engine, expire_id).status
            if (
                s_rec is ListingStatus.PUBLISHED
                and s_pen is ListingStatus.PUBLISHED
                and s_exp is ListingStatus.EXPIRED
            ):
                break
            time.sleep(0.02)
        else:
            pytest.fail(
                f"Mixed workload did not complete: recover={s_rec}, pending={s_pen}, expire={s_exp}"
            )
    finally:
        assert pool.stop(timeout=5.0) is True

    assert _load(clean_db_engine, blocked_pub_id).status is ListingStatus.PUBLISHED
