"""M5.2 focused cross-phase concurrency gap and mixed-workload PostgreSQL 17 tests."""

from __future__ import annotations

import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from sqlalchemy import Engine, select, text
from tests.integration.test_listing_expiry import _bootstrap

from listing_moderation.adapters.inbound.worker import ModerationWorkerPool
from listing_moderation.adapters.outbound.postgres.engine import create_db_engine
from listing_moderation.adapters.outbound.postgres.listings import (
    get_listing_by_id,
    insert_listing,
)
from listing_moderation.adapters.outbound.postgres.moderation import (
    PostgresAutomatedModerationUnitOfWork,
    PostgresHumanModerationUnitOfWork,
)
from listing_moderation.adapters.outbound.postgres.schema import listings_table
from listing_moderation.application.moderation import (
    AutomatedModerationService,
    HumanModerationService,
    ModerationPassStatus,
    ResolveHumanDecisionCommand,
)
from listing_moderation.domain.listings import (
    ACTIVE_LISTING_STATUSES,
    AutomatedOutcome,
    HumanOutcome,
    ListingRecord,
    ListingStatus,
)
from listing_moderation.domain.moderation import ModerationFactError

pytestmark = pytest.mark.integration


@pytest.fixture
def verification_engine(
    clean_db_engine: Engine,
    database_url: str,
    alembic_ini_path: Path,
    seed_dir: Path,
):
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    engine = create_db_engine(
        database_url,
        connect_timeout_seconds=5,
        pool_size=8,
        max_overflow=4,
        lock_timeout_ms=2000,
    )
    try:
        yield engine
    finally:
        engine.dispose()


def _db_now(engine: Engine) -> datetime:
    with engine.connect() as conn:
        return conn.execute(text("SELECT now()")).scalar_one()


def _load(engine: Engine, listing_id: UUID) -> ListingRecord:
    with engine.connect() as conn:
        record = get_listing_by_id(conn, listing_id)
    assert record is not None
    return record


def _wait_until(predicate, *, timeout_seconds: float = 10.0, interval: float = 0.05) -> None:
    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(interval)
    raise AssertionError(f"Condition not met within {timeout_seconds}s")


def test_expiry_vs_automated_approval_both_winners(verification_engine: Engine) -> None:
    """Deterministic lock-synchronized race between expiry and automated approval.

    Case A: Expiry holds seller lock -> automated moderation defers on NOWAIT without
    charging failure budget -> expiry commits -> automated moderation retries and publishes.
    Case B: Automated moderation holds seller lock -> expiry defers on NOWAIT without
    charging failure budget -> automated moderation rejects R3 -> expiry retries and expires.
    """
    now = _db_now(verification_engine)
    old_published_at = now - timedelta(seconds=120)

    # --- Case A: Expiry wins ---
    exp_a_id = uuid4()
    cand_a_id = uuid4()
    with verification_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=exp_a_id,
            seller_id="s-1001",
            category_id="c-phones",
            title="Race Case A Phone",
            description="Same phone",
            price_vnd=15_000_000,
            status=ListingStatus.PUBLISHED,
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=[{"rule_id": "R4", "message": "trusted"}],
            automated_decided_at=old_published_at,
            published_at=old_published_at,
        )
        insert_listing(
            conn,
            listing_id=cand_a_id,
            seller_id="s-1001",
            category_id="c-phones",
            title="Race Case A Phone",
            description="Same phone",
            price_vnd=15_000_000,
            status=ListingStatus.PENDING,
        )

    seller_locked_a = threading.Event()
    release_expiry_a = threading.Event()

    class _HoldingExpiryUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_lock = tx.lock_seller

                def _lock_and_wait(seller_id: str) -> None:
                    orig_lock(seller_id)
                    seller_locked_a.set()
                    assert release_expiry_a.wait(timeout=5.0)

                tx.lock_seller = _lock_and_wait  # type: ignore[method-assign]
                yield tx

    expiry_svc = AutomatedModerationService(
        _HoldingExpiryUoW(verification_engine),
        contention_defer_ms=lambda: 50,
    )
    mod_svc = AutomatedModerationService(
        PostgresAutomatedModerationUnitOfWork(verification_engine),
        contention_defer_ms=lambda: 50,
    )

    with ThreadPoolExecutor(max_workers=2) as pool:
        exp_fut = pool.submit(expiry_svc.expire_next_published, ttl_seconds=60)
        assert seller_locked_a.wait(timeout=5.0)
        mod_first = mod_svc.process_next_pending()
        assert mod_first.status is ModerationPassStatus.DEFERRED_CONTENTION
        assert mod_first.listing_id == cand_a_id
        assert _load(verification_engine, cand_a_id).failure_count == 0

        release_expiry_a.set()
        exp_res = exp_fut.result(timeout=5.0)
        assert exp_res.status is ModerationPassStatus.PROCESSED
        assert exp_res.listing_status is ListingStatus.EXPIRED

    # Once deferral elapses, candidate sees expired row as inactive and publishes.
    _wait_until(
        lambda: (
            (next_at := _load(verification_engine, cand_a_id).next_attempt_at) is None
            or _db_now(verification_engine) >= next_at
        )
    )
    mod_second = mod_svc.process_next_pending()
    assert mod_second.status is ModerationPassStatus.PROCESSED
    assert mod_second.listing_status is ListingStatus.PUBLISHED

    final_exp_a = _load(verification_engine, exp_a_id)
    final_cand_a = _load(verification_engine, cand_a_id)
    assert final_exp_a.status is ListingStatus.EXPIRED
    assert final_exp_a.published_at == old_published_at
    assert final_exp_a.expired_at is not None
    assert final_cand_a.status is ListingStatus.PUBLISHED
    assert final_cand_a.failure_count == 0

    # --- Case B: Automated moderation wins seller lock while published row is still active ---
    exp_b_id = uuid4()
    cand_b_id = uuid4()
    with verification_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=exp_b_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Race Case B Phone",
            description="Same phone B",
            price_vnd=15_000_000,
            status=ListingStatus.PUBLISHED,
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=[{"rule_id": "DEFAULT", "message": "ok"}],
            automated_decided_at=old_published_at,
            published_at=old_published_at,
        )
        insert_listing(
            conn,
            listing_id=cand_b_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Race Case B Phone",
            description="Same phone B",
            price_vnd=15_000_000,
            status=ListingStatus.PENDING,
        )

    seller_locked_b = threading.Event()
    release_mod_b = threading.Event()

    class _HoldingModUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_lock = tx.lock_and_load_seller

                def _lock_and_wait(seller_id: str):
                    seller = orig_lock(seller_id)
                    seller_locked_b.set()
                    assert release_mod_b.wait(timeout=5.0)
                    return seller

                tx.lock_and_load_seller = _lock_and_wait  # type: ignore[method-assign]
                yield tx

    holding_mod_svc = AutomatedModerationService(
        _HoldingModUoW(verification_engine),
        contention_defer_ms=lambda: 50,
    )
    plain_expiry_svc = AutomatedModerationService(
        PostgresAutomatedModerationUnitOfWork(verification_engine),
        contention_defer_ms=lambda: 50,
    )

    with ThreadPoolExecutor(max_workers=2) as pool:
        mod_fut = pool.submit(holding_mod_svc.process_next_pending)
        assert seller_locked_b.wait(timeout=5.0)
        exp_first = plain_expiry_svc.expire_next_published(ttl_seconds=60)
        assert exp_first.status is ModerationPassStatus.DEFERRED_CONTENTION
        assert exp_first.listing_id == exp_b_id
        assert _load(verification_engine, exp_b_id).failure_count == 0

        release_mod_b.set()
        mod_res = mod_fut.result(timeout=5.0)
        assert mod_res.status is ModerationPassStatus.PROCESSED
        assert mod_res.listing_status is ListingStatus.AUTO_REJECTED

    _wait_until(
        lambda: (
            (next_at := _load(verification_engine, exp_b_id).next_attempt_at) is None
            or _db_now(verification_engine) >= next_at
        )
    )
    exp_second = plain_expiry_svc.expire_next_published(ttl_seconds=60)
    assert exp_second.status is ModerationPassStatus.PROCESSED
    assert exp_second.listing_status is ListingStatus.EXPIRED

    final_cand_b = _load(verification_engine, cand_b_id)
    final_exp_b = _load(verification_engine, exp_b_id)
    assert final_cand_b.status is ListingStatus.AUTO_REJECTED
    assert final_cand_b.automated_reasons is not None
    assert final_cand_b.automated_reasons[0]["rule_id"] == "R3"
    assert final_cand_b.automated_reasons[0]["detail"]["duplicate_status"] == "published"
    assert final_exp_b.status is ListingStatus.EXPIRED
    assert final_exp_b.failure_count == 0


@pytest.mark.parametrize(
    "phase",
    [ListingStatus.PENDING, ListingStatus.AUTO_APPROVED, ListingStatus.PUBLISHED],
)
def test_delayed_failure_recording_rejected_after_successful_phase_transition(
    verification_engine: Engine,
    phase: ListingStatus,
) -> None:
    """A delayed record_item_failure cannot overwrite a committed phase transition."""
    now = _db_now(verification_engine)
    old_ts = now - timedelta(seconds=120)
    listing_id = uuid4()

    with verification_engine.begin() as conn:
        if phase is ListingStatus.PENDING:
            insert_listing(
                conn,
                listing_id=listing_id,
                seller_id="s-1001",
                category_id="c-phones",
                title="Delayed Failure Pending",
                description="Clean",
                price_vnd=15_000_000,
                status=ListingStatus.PENDING,
            )
        elif phase is ListingStatus.AUTO_APPROVED:
            insert_listing(
                conn,
                listing_id=listing_id,
                seller_id="s-1001",
                category_id="c-phones",
                title="Delayed Failure AutoApproved",
                description="Clean",
                price_vnd=15_000_000,
                status=ListingStatus.AUTO_APPROVED,
                automated_outcome=AutomatedOutcome.APPROVED,
                automated_reasons=[{"rule_id": "R4", "message": "trusted"}],
                automated_decided_at=old_ts,
            )
        else:
            insert_listing(
                conn,
                listing_id=listing_id,
                seller_id="s-1001",
                category_id="c-phones",
                title="Delayed Failure Published",
                description="Clean",
                price_vnd=15_000_000,
                status=ListingStatus.PUBLISHED,
                automated_outcome=AutomatedOutcome.APPROVED,
                automated_reasons=[{"rule_id": "R4", "message": "trusted"}],
                automated_decided_at=old_ts,
                published_at=old_ts,
            )

    uow = PostgresAutomatedModerationUnitOfWork(verification_engine)
    service = AutomatedModerationService(uow)

    # Execute the real phase transition to commit.
    if phase is ListingStatus.PENDING:
        res = service.process_next_pending()
        assert res.status is ModerationPassStatus.PROCESSED
        expected_final_status = ListingStatus.PUBLISHED
    elif phase is ListingStatus.AUTO_APPROVED:
        pub = service.recover_next_auto_approved()
        assert pub.status.value == "published"
        expected_final_status = ListingStatus.PUBLISHED
    else:
        exp = service.expire_next_published(ttl_seconds=60)
        assert exp.status is ModerationPassStatus.PROCESSED
        expected_final_status = ListingStatus.EXPIRED

    after_transition = _load(verification_engine, listing_id)
    assert after_transition.status is expected_final_status

    # Delayed failure recording using the pre-transition observation must be rejected.
    recorded = uow.record_item_failure(
        listing_id=listing_id,
        phase=phase,
        expected_retry_generation=0,
        expected_failure_count=0,
        expected_next_attempt_at=None,
        ttl_seconds=60 if phase is ListingStatus.PUBLISHED else None,
    )
    assert recorded is False

    final = _load(verification_engine, listing_id)
    assert final.status is expected_final_status
    assert final.failure_count == 0
    assert final.last_error_code is None
    assert final.last_failed_at is None
    assert final.processing_blocked_at is None
    assert final.published_at == after_transition.published_at
    assert final.expired_at == after_transition.expired_at
    assert final.automated_decided_at == after_transition.automated_decided_at


def test_mixed_workload_worker_human_and_operator_convergence(
    verification_engine: Engine,
) -> None:
    """Deterministic mixed workload with 2-slot worker, human decisions, and operator requeue."""
    now = _db_now(verification_engine)
    old_ts = now - timedelta(seconds=120)
    future_ts = now + timedelta(hours=1)

    # 1. Pending DEFAULT & R4 (auto-approved -> published)
    pending_default_id = uuid4()
    pending_r4_id = uuid4()
    # 2. Pending R1 (auto_rejected)
    pending_r1_id = uuid4()
    # 3. Pending R5 (needs_human) -> resolved concurrently via HumanModerationService
    human_approve_id = uuid4()
    human_reject_id = uuid4()
    # 4. Two duplicate pending listings for the same seller -> at most one active
    dup_a_id = uuid4()
    dup_b_id = uuid4()
    # 5. Committed auto_approved awaiting publication recovery
    recover_id = uuid4()
    # 6. Published listing eligible for expiry
    expire_id = uuid4()
    # 7. Future-deferred pending listing (must remain protected)
    deferred_id = uuid4()
    # 8. Blocked active auto_approved listing + competing duplicate pending listing
    blocked_active_id = uuid4()
    dup_of_blocked_id = uuid4()
    # 9. Blocked pending listing -> operator requeues concurrently -> published
    blocked_requeue_id = uuid4()
    # 10. Confirmed item-specific failure (injected once via ModerationFactError)
    poison_id = uuid4()
    # 11. Independent healthy listing for another seller
    other_seller_id = uuid4()

    with verification_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=pending_default_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Mixed Default Phone",
            description="Healthy default listing",
            price_vnd=15_000_000,
        )
        insert_listing(
            conn,
            listing_id=pending_r4_id,
            seller_id="s-1001",
            category_id="c-phones",
            title="Mixed Trusted Phone",
            description="Healthy R4 listing",
            price_vnd=50_000_000,
        )
        insert_listing(
            conn,
            listing_id=pending_r1_id,
            seller_id="s-1001",
            category_id="c-phones",
            title="Mixed fake phone",
            description="Should hit R1",
            price_vnd=15_000_000,
        )
        insert_listing(
            conn,
            listing_id=human_approve_id,
            seller_id="s-1004",
            category_id="c-phones",
            title="Mixed Human Approve",
            description="Escalates via R5",
            price_vnd=15_000_000,
        )
        insert_listing(
            conn,
            listing_id=human_reject_id,
            seller_id="s-1004",
            category_id="c-phones",
            title="Mixed Human Reject",
            description="Escalates via R5",
            price_vnd=15_000_000,
        )
        for dup_id in (dup_a_id, dup_b_id):
            insert_listing(
                conn,
                listing_id=dup_id,
                seller_id="s-1002",
                category_id="c-laptops",
                title="Mixed Duplicate Laptop",
                description="Identical item",
                price_vnd=20_000_000,
            )
        insert_listing(
            conn,
            listing_id=recover_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Mixed Recovery Phone",
            description="Awaiting publication",
            price_vnd=14_000_000,
            status=ListingStatus.AUTO_APPROVED,
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=[{"rule_id": "DEFAULT", "message": "ok"}],
            automated_decided_at=old_ts,
        )
        insert_listing(
            conn,
            listing_id=expire_id,
            seller_id="s-1001",
            category_id="c-laptops",
            title="Mixed Expirable Laptop",
            description="Past TTL",
            price_vnd=22_000_000,
            status=ListingStatus.PUBLISHED,
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=[{"rule_id": "R4", "message": "trusted"}],
            automated_decided_at=old_ts,
            published_at=old_ts,
        )
        insert_listing(
            conn,
            listing_id=deferred_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Mixed Deferred Phone",
            description="Future next_attempt_at",
            price_vnd=15_000_000,
            next_attempt_at=future_ts,
        )
        insert_listing(
            conn,
            listing_id=blocked_active_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Mixed Blocked Active",
            description="Protects R3",
            price_vnd=16_000_000,
            status=ListingStatus.AUTO_APPROVED,
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=[{"rule_id": "DEFAULT", "message": "ok"}],
            automated_decided_at=old_ts,
            failure_count=5,
            last_error_code="invalid_item_facts",
            last_failed_at=old_ts,
            processing_blocked_at=old_ts,
        )
        insert_listing(
            conn,
            listing_id=dup_of_blocked_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Mixed Blocked Active",
            description="Protects R3",
            price_vnd=16_000_000,
        )
        insert_listing(
            conn,
            listing_id=blocked_requeue_id,
            seller_id="s-1001",
            category_id="c-phones",
            title="Mixed Requeue Phone",
            description="Will be requeued",
            price_vnd=15_000_000,
            status=ListingStatus.PENDING,
            failure_count=5,
            last_error_code="invalid_item_facts",
            last_failed_at=old_ts,
            processing_blocked_at=old_ts,
        )
        insert_listing(
            conn,
            listing_id=poison_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Mixed Poison Phone",
            description="Injected item fact failure",
            price_vnd=15_000_000,
        )
        insert_listing(
            conn,
            listing_id=other_seller_id,
            seller_id="s-1006",
            category_id="c-laptops",
            title="Mixed Other Seller Laptop",
            description="Independent healthy seller",
            price_vnd=21_000_000,
        )

    # Inject a deterministic ModerationFactError only when poison_id is claimed.
    class _PoisonAwareUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_load_cat = tx.load_category
                claimed_id: list[UUID] = []
                orig_claim = tx.claim_next_pending_listing

                def _claim():
                    item = orig_claim()
                    if item is not None:
                        claimed_id.append(item.listing.id)
                    return item

                def _load_cat(cat_id: str):
                    if claimed_id and claimed_id[-1] == poison_id:
                        raise ModerationFactError("Injected item-specific fact error")
                    return orig_load_cat(cat_id)

                tx.claim_next_pending_listing = _claim  # type: ignore[method-assign]
                tx.load_category = _load_cat  # type: ignore[method-assign]
                yield tx

    uow = _PoisonAwareUoW(verification_engine)
    worker_service = AutomatedModerationService(uow, contention_defer_ms=lambda: 50)
    human_service = HumanModerationService(
        PostgresHumanModerationUnitOfWork(verification_engine)
    )
    pool = ModerationWorkerPool(
        worker_service,
        concurrency=2,
        poll_interval_ms=50,
        listing_ttl_seconds=60,
    )

    pool.start()
    try:
        # Concurrently requeue the blocked pending listing while workers are running.
        new_gen = uow.requeue_blocked(blocked_requeue_id)
        assert new_gen == 1

        # Wait until both human-escalation listings reach needs_human, then resolve concurrently.
        _wait_until(
            lambda: (
                _load(verification_engine, human_approve_id).status is ListingStatus.NEEDS_HUMAN
                and _load(verification_engine, human_reject_id).status is ListingStatus.NEEDS_HUMAN
            )
        )
        with ThreadPoolExecutor(max_workers=2) as human_pool:
            f_app = human_pool.submit(
                human_service.resolve,
                ResolveHumanDecisionCommand(
                    listing_id=human_approve_id,
                    outcome=HumanOutcome.APPROVED,
                    moderator_id="mod-1",
                    note="verified",
                ),
            )
            f_rej = human_pool.submit(
                human_service.resolve,
                ResolveHumanDecisionCommand(
                    listing_id=human_reject_id,
                    outcome=HumanOutcome.REJECTED,
                    moderator_id="mod-2",
                ),
            )
            assert f_app.result(timeout=5.0).status is ListingStatus.PUBLISHED
            assert f_rej.result(timeout=5.0).status is ListingStatus.REJECTED

        # Wait for all healthy eligible work to reach its expected final state.
        def _all_converged() -> bool:
            return (
                _load(verification_engine, pending_default_id).status is ListingStatus.PUBLISHED
                and _load(verification_engine, pending_r4_id).status is ListingStatus.PUBLISHED
                and _load(verification_engine, pending_r1_id).status is ListingStatus.AUTO_REJECTED
                and _load(verification_engine, recover_id).status is ListingStatus.PUBLISHED
                and _load(verification_engine, expire_id).status is ListingStatus.EXPIRED
                and _load(verification_engine, dup_of_blocked_id).status
                is ListingStatus.AUTO_REJECTED
                and _load(verification_engine, blocked_requeue_id).status
                is ListingStatus.PUBLISHED
                and _load(verification_engine, other_seller_id).status is ListingStatus.PUBLISHED
                and _load(verification_engine, poison_id).failure_count >= 1
                and sorted(
                    [
                        _load(verification_engine, dup_a_id).status.value,
                        _load(verification_engine, dup_b_id).status.value,
                    ]
                )
                == ["auto_rejected", "published"]
            )

        _wait_until(_all_converged, timeout_seconds=10.0)
    finally:
        assert pool.stop(timeout=10.0) is True

    # Verify persisted database invariants after clean shutdown.
    assert _load(verification_engine, deferred_id).status is ListingStatus.PENDING
    assert _load(verification_engine, deferred_id).failure_count == 0
    assert _load(verification_engine, deferred_id).next_attempt_at == future_ts

    blocked_active = _load(verification_engine, blocked_active_id)
    assert blocked_active.status is ListingStatus.AUTO_APPROVED
    assert blocked_active.processing_blocked_at == old_ts
    assert blocked_active.failure_count == 5

    dup_of_blocked = _load(verification_engine, dup_of_blocked_id)
    assert dup_of_blocked.status is ListingStatus.AUTO_REJECTED
    assert dup_of_blocked.automated_reasons is not None
    assert dup_of_blocked.automated_reasons[0]["rule_id"] == "R3"

    requeued = _load(verification_engine, blocked_requeue_id)
    assert requeued.status is ListingStatus.PUBLISHED
    assert requeued.retry_generation == 1
    assert requeued.failure_count == 0
    assert requeued.processing_blocked_at is None

    recovered = _load(verification_engine, recover_id)
    assert recovered.status is ListingStatus.PUBLISHED
    assert recovered.automated_decided_at == old_ts

    expired = _load(verification_engine, expire_id)
    assert expired.status is ListingStatus.EXPIRED
    assert expired.published_at == old_ts
    assert expired.automated_decided_at == old_ts
    assert expired.expired_at is not None

    poison = _load(verification_engine, poison_id)
    assert poison.status is ListingStatus.PENDING
    assert poison.failure_count >= 1
    assert poison.last_error_code == "invalid_item_facts"

    # Global check: zero duplicate active identities across the entire table.
    with verification_engine.connect() as conn:
        active_rows = conn.execute(
            select(
                listings_table.c.seller_id,
                listings_table.c.category_id,
                listings_table.c.price_vnd,
                listings_table.c.normalized_title,
                listings_table.c.normalized_description,
            ).where(listings_table.c.status.in_([s.value for s in ACTIVE_LISTING_STATUSES]))
        ).all()
    assert len(active_rows) == len(set(active_rows))
