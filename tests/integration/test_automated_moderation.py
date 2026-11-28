from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, delete, select, text, update

from listing_moderation.adapters.inbound.cli.bootstrap import run_bootstrap
from listing_moderation.adapters.inbound.http.app import create_app
from listing_moderation.adapters.inbound.worker import (
    ModerationWorkerPool,
    create_worker_engine,
)
from listing_moderation.adapters.outbound.postgres.listings import (
    get_listing_by_id,
    insert_listing,
)
from listing_moderation.adapters.outbound.postgres.moderation import (
    PostgresAutomatedModerationTransaction,
    PostgresAutomatedModerationUnitOfWork,
)
from listing_moderation.adapters.outbound.postgres.schema import (
    banned_keywords_table,
    listings_table,
    sellers_table,
)
from listing_moderation.application.errors import DatabaseInternalError, DatabaseUnavailableError
from listing_moderation.application.moderation import (
    AutomatedModerationService,
    ModerationPassStatus,
)
from listing_moderation.config import Settings
from listing_moderation.domain.listings import AutomatedOutcome, ListingStatus

pytestmark = pytest.mark.integration


def _settings_for(
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
    **overrides: object,
) -> Settings:
    return Settings(
        database_url=database_url,
        seed_dir=seed_dir,
        alembic_ini_path=alembic_ini_path,
        db_connect_timeout_seconds=3,
        readiness_statement_timeout_ms=2000,
        **overrides,
    )


def _bootstrap(database_url: str, seed_dir: Path, alembic_ini_path: Path) -> Settings:
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    run_bootstrap(settings)
    return settings


def _seed_pending(
    engine: Engine,
    *,
    seller_id: str = "s-1002",
    category_id: str = "c-phones",
    title: str = "iPhone 15 128GB",
    description: str = "Clean phone in good condition",
    price_vnd: int = 6_000_000,
    **extra: object,
) -> UUID:
    listing_id = uuid4()
    with engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=listing_id,
            seller_id=seller_id,
            category_id=category_id,
            title=title,
            description=description,
            price_vnd=price_vnd,
            **extra,
        )
    return listing_id


def _load(engine: Engine, listing_id: UUID):
    with engine.connect() as conn:
        record = get_listing_by_id(conn, listing_id)
    assert record is not None
    return record


# ---------------------------------------------------------------------------
# 1. All automated moderation outcomes and metadata reset
# ---------------------------------------------------------------------------


def test_all_moderation_outcomes_persist_atomically_and_project_via_http(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = _bootstrap(database_url, seed_dir, alembic_ini_path)
    service = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(clean_db_engine))
    now = datetime.now(UTC)

    # 1. R1 banned keyword -> auto_rejected
    id_r1 = _seed_pending(
        clean_db_engine,
        seller_id="s-1001",
        title="Brand new replica phone",
        created_at=now - timedelta(seconds=70),
    )
    # 2. R4 trusted seller (s-1001, trust=92, price bypassed) -> auto_approved -> published
    id_r4 = _seed_pending(
        clean_db_engine,
        seller_id="s-1001",
        title="Trusted high price phone",
        price_vnd=50_000_000,
        created_at=now - timedelta(seconds=60),
    )
    # 3. R3 duplicate of R4 published listing (normalized text match) -> auto_rejected
    id_r3 = _seed_pending(
        clean_db_engine,
        seller_id="s-1001",
        title="  TRUSTED   High Price Phone  ",
        description="CLEAN\tphone\nin good condition",
        price_vnd=50_000_000,
        created_at=now - timedelta(seconds=50),
    )
    # 4. R2 price anomaly (verified ordinary seller s-1002, >3x median 6M) -> needs_human
    id_r2 = _seed_pending(
        clean_db_engine,
        seller_id="s-1002",
        title="Expensive ordinary phone",
        price_vnd=18_000_001,
        created_at=now - timedelta(seconds=40),
    )
    # 5. R5 unverified seller (s-1004, trust=70, verified=False, normal price) -> needs_human
    id_r5 = _seed_pending(
        clean_db_engine,
        seller_id="s-1004",
        title="Unverified normal phone",
        price_vnd=6_000_000,
        created_at=now - timedelta(seconds=30),
    )
    # 6. Combined R2 + R5 (s-1004 unverified + price < 1/3 median) -> needs_human with R2 then R5
    id_r2_r5 = _seed_pending(
        clean_db_engine,
        seller_id="s-1004",
        title="Unverified cheap phone",
        price_vnd=1_000_000,
        created_at=now - timedelta(seconds=20),
    )
    # 7. DEFAULT approval (s-1002 verified ordinary, normal price) with prior failure metadata reset
    id_default = _seed_pending(
        clean_db_engine,
        seller_id="s-1002",
        title="Ordinary normal phone",
        price_vnd=6_000_000,
        created_at=now - timedelta(seconds=10),
        failure_count=2,
        next_attempt_at=now - timedelta(seconds=1),
        last_error_code="transient_test",
        last_failed_at=now - timedelta(seconds=5),
        retry_generation=3,
    )

    results = [service.process_next_pending() for _ in range(7)]
    assert [r.listing_id for r in results] == [
        id_r1,
        id_r4,
        id_r3,
        id_r2,
        id_r5,
        id_r2_r5,
        id_default,
    ]
    assert all(r.status is ModerationPassStatus.PROCESSED for r in results)
    assert service.process_next_pending().status is ModerationPassStatus.IDLE

    rec_r1 = _load(clean_db_engine, id_r1)
    assert rec_r1.status is ListingStatus.AUTO_REJECTED
    assert rec_r1.automated_outcome is AutomatedOutcome.REJECTED
    assert rec_r1.automated_reasons is not None
    assert [r["rule_id"] for r in rec_r1.automated_reasons] == ["R1"]
    assert rec_r1.automated_decided_at is not None
    assert rec_r1.published_at is None

    rec_r4 = _load(clean_db_engine, id_r4)
    assert rec_r4.status is ListingStatus.PUBLISHED
    assert rec_r4.automated_outcome is AutomatedOutcome.APPROVED
    assert rec_r4.automated_reasons is not None
    assert [r["rule_id"] for r in rec_r4.automated_reasons] == ["R4"]
    assert rec_r4.published_at is not None

    rec_r3 = _load(clean_db_engine, id_r3)
    assert rec_r3.status is ListingStatus.AUTO_REJECTED
    assert rec_r3.automated_outcome is AutomatedOutcome.REJECTED
    assert rec_r3.automated_reasons is not None
    assert [r["rule_id"] for r in rec_r3.automated_reasons] == ["R3"]
    assert rec_r3.automated_reasons[0]["detail"]["duplicate_listing_id"] == str(id_r4)
    assert rec_r3.automated_reasons[0]["detail"]["duplicate_status"] == "published"

    rec_r2 = _load(clean_db_engine, id_r2)
    assert rec_r2.status is ListingStatus.NEEDS_HUMAN
    assert [r["rule_id"] for r in rec_r2.automated_reasons or []] == ["R2"]

    rec_r5 = _load(clean_db_engine, id_r5)
    assert rec_r5.status is ListingStatus.NEEDS_HUMAN
    assert [r["rule_id"] for r in rec_r5.automated_reasons or []] == ["R5"]

    rec_r2_r5 = _load(clean_db_engine, id_r2_r5)
    assert rec_r2_r5.status is ListingStatus.NEEDS_HUMAN
    assert [r["rule_id"] for r in rec_r2_r5.automated_reasons or []] == ["R2", "R5"]

    rec_default = _load(clean_db_engine, id_default)
    assert rec_default.status is ListingStatus.PUBLISHED
    assert rec_default.automated_outcome is AutomatedOutcome.APPROVED
    assert rec_default.automated_reasons == [
        {
            "rule_id": "DEFAULT",
            "message": "No applicable rejection or escalation rule was triggered.",
        }
    ]
    assert rec_default.published_at is not None
    assert rec_default.failure_count == 0
    assert rec_default.next_attempt_at is None
    assert rec_default.last_error_code is None
    assert rec_default.last_failed_at is None
    assert rec_default.retry_generation == 3

    # Verify public HTTP GET projection reflects committed automated results after publication.
    app = create_app(settings=settings)
    with TestClient(app) as client:
        resp = client.get(f"/v1/listings/{id_default}")
        assert resp.status_code == 200
        body = resp.json()
        assert body["status"] == "published"
        assert body["decided_at"] is not None
        assert body["decision"]["outcome"] == "approved"
        assert body["decision"]["reasons"] == [
            {
                "rule_id": "DEFAULT",
                "message": "No applicable rejection or escalation rule was triggered.",
            }
        ]


def test_r3_active_duplicate_scope_matches_only_auto_approved_and_published(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = datetime.now(UTC)
    common = {
        "seller_id": "s-1002",
        "category_id": "c-phones",
        "title": "Samsung Galaxy S24",
        "description": "Mint condition",
        "price_vnd": 6_000_000,
    }
    # Non-active statuses must NOT block approval: auto_rejected, needs_human, rejected, expired.
    _seed_pending(
        clean_db_engine,
        **common,
        status=ListingStatus.AUTO_REJECTED,
        automated_outcome=AutomatedOutcome.REJECTED,
        automated_reasons=[{"rule_id": "R1", "message": "old"}],
        automated_decided_at=now - timedelta(hours=4),
    )
    _seed_pending(
        clean_db_engine,
        **common,
        status=ListingStatus.NEEDS_HUMAN,
        automated_outcome=AutomatedOutcome.ESCALATED,
        automated_reasons=[{"rule_id": "R5", "message": "old"}],
        automated_decided_at=now - timedelta(hours=3),
    )
    _seed_pending(
        clean_db_engine,
        **common,
        status=ListingStatus.REJECTED,
        automated_outcome=AutomatedOutcome.ESCALATED,
        automated_reasons=[{"rule_id": "R5", "message": "old"}],
        automated_decided_at=now - timedelta(hours=3),
        human_outcome="rejected",
        human_reasons=[{"rule_id": "HUMAN", "message": "no"}],
        human_decided_at=now - timedelta(hours=2),
    )
    _seed_pending(
        clean_db_engine,
        **common,
        status=ListingStatus.EXPIRED,
        automated_outcome=AutomatedOutcome.APPROVED,
        automated_reasons=[{"rule_id": "DEFAULT", "message": "old"}],
        automated_decided_at=now - timedelta(hours=5),
        published_at=now - timedelta(hours=4),
        expired_at=now - timedelta(hours=1),
    )

    # First pending listing approves and immediately publishes because none of the above are active.
    first_id = _seed_pending(clean_db_engine, **common, created_at=now - timedelta(seconds=20))
    service = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(clean_db_engine))
    first_res = service.process_next_pending()
    assert first_res.listing_id == first_id
    assert first_res.listing_status is ListingStatus.PUBLISHED

    # A second identical pending listing must be rejected by R3 citing the published listing.
    second_id = _seed_pending(clean_db_engine, **common, created_at=now - timedelta(seconds=10))
    second_res = service.process_next_pending()
    assert second_res.listing_id == second_id
    assert second_res.listing_status is ListingStatus.AUTO_REJECTED
    second_rec = _load(clean_db_engine, second_id)
    assert second_rec.automated_reasons is not None
    assert second_rec.automated_reasons[0]["rule_id"] == "R3"
    assert second_rec.automated_reasons[0]["detail"]["duplicate_listing_id"] == str(first_id)
    assert second_rec.automated_reasons[0]["detail"]["duplicate_status"] == "published"

    # An uncommitted-publication auto_approved row must also block duplicates under R3.
    other_common = {
        "seller_id": "s-1002",
        "category_id": "c-phones",
        "title": "Google Pixel 9",
        "description": "Unpublished active row",
        "price_vnd": 6_000_000,
    }
    active_unpub_id = _seed_pending(
        clean_db_engine,
        **other_common,
        status=ListingStatus.AUTO_APPROVED,
        automated_outcome=AutomatedOutcome.APPROVED,
        automated_reasons=[{"rule_id": "DEFAULT", "message": "approved"}],
        automated_decided_at=now - timedelta(seconds=30),
    )
    third_id = _seed_pending(clean_db_engine, **other_common, created_at=now - timedelta(seconds=5))
    third_res = service.process_next_pending()
    assert third_res.listing_id == third_id
    assert third_res.listing_status is ListingStatus.AUTO_REJECTED
    third_rec = _load(clean_db_engine, third_id)
    assert third_rec.automated_reasons is not None
    assert third_rec.automated_reasons[0]["rule_id"] == "R3"
    assert third_rec.automated_reasons[0]["detail"]["duplicate_listing_id"] == str(active_unpub_id)
    assert third_rec.automated_reasons[0]["detail"]["duplicate_status"] == "auto_approved"


# ---------------------------------------------------------------------------
# 2. R1 lock-free fast path & independent sellers
# ---------------------------------------------------------------------------


def test_r1_rejection_succeeds_without_acquiring_seller_lock(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_pending(clean_db_engine, seller_id="s-1002", title="Fake designer watch")

    holder_engine = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    worker_engine = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    try:
        with holder_engine.connect() as holder_conn, holder_conn.begin():
            holder_conn.execute(
                select(sellers_table.c.id)
                .where(sellers_table.c.id == "s-1002")
                .with_for_update()
            ).one()

            service = AutomatedModerationService(
                PostgresAutomatedModerationUnitOfWork(worker_engine)
            )
            result = service.process_next_pending()

        assert result.status is ModerationPassStatus.PROCESSED
        assert result.listing_id == listing_id
        assert result.listing_status is ListingStatus.AUTO_REJECTED
        rec = _load(clean_db_engine, listing_id)
        assert rec.status is ListingStatus.AUTO_REJECTED
        assert [r["rule_id"] for r in rec.automated_reasons or []] == ["R1"]
    finally:
        holder_engine.dispose()
        worker_engine.dispose()


def test_different_sellers_can_be_processed_independently_under_seller_lock(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    id_a = _seed_pending(clean_db_engine, seller_id="s-1001", title="Seller A phone")
    id_b = _seed_pending(clean_db_engine, seller_id="s-1002", title="Seller B phone")

    barrier = threading.Barrier(2)

    class _BarrierUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                original_lock = tx.lock_and_load_seller

                def _synced_lock(seller_id: str):
                    seller = original_lock(seller_id)
                    barrier.wait(timeout=5.0)
                    return seller

                tx.lock_and_load_seller = _synced_lock  # type: ignore[method-assign]
                yield tx

    worker_engine = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    try:
        service = AutomatedModerationService(_BarrierUoW(worker_engine))
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(service.process_next_pending) for _ in range(2)]
            results = [f.result(timeout=10.0) for f in futures]

        assert all(r.status is ModerationPassStatus.PROCESSED for r in results)
        assert {r.listing_id for r in results} == {id_a, id_b}
        assert _load(clean_db_engine, id_a).status is ListingStatus.PUBLISHED
        assert _load(clean_db_engine, id_b).status is ListingStatus.PUBLISHED
    finally:
        worker_engine.dispose()


# ---------------------------------------------------------------------------
# 3. Concurrency: SKIP LOCKED, duplicate arbitration, READ COMMITTED visibility
# ---------------------------------------------------------------------------


def test_two_workers_cannot_claim_same_pending_listing_simultaneously(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = datetime.now(UTC)
    id_first = _seed_pending(clean_db_engine, title="First", created_at=now - timedelta(seconds=10))
    id_second = _seed_pending(
        clean_db_engine, title="Second", created_at=now - timedelta(seconds=5)
    )

    eng1 = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    eng2 = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    try:
        with eng1.connect() as conn1, conn1.begin():
            claimed_1 = PostgresAutomatedModerationTransaction(conn1).claim_next_pending_listing()
            assert claimed_1 is not None
            assert claimed_1.listing.id == id_first

            with eng2.connect() as conn2, conn2.begin():
                claimed_2 = PostgresAutomatedModerationTransaction(
                    conn2
                ).claim_next_pending_listing()
                assert claimed_2 is not None
                assert claimed_2.listing.id == id_second

                # With both pending rows locked, a third claim immediately returns None.
                with clean_db_engine.connect() as conn3, conn3.begin():
                    assert (
                        PostgresAutomatedModerationTransaction(conn3).claim_next_pending_listing()
                        is None
                    )
    finally:
        eng1.dispose()
        eng2.dispose()


def test_concurrent_identical_listings_produce_at_most_one_active_approval(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    id_1 = _seed_pending(
        clean_db_engine,
        seller_id="s-1002",
        title="  MacBook  Pro 14 ",
        description="Like new\n2024",
        price_vnd=6_000_000,
    )
    id_2 = _seed_pending(
        clean_db_engine,
        seller_id="s-1002",
        title="macbook pro 14",
        description="like   new 2024",
        price_vnd=6_000_000,
    )

    claim_barrier = threading.Barrier(2)
    winner_holding_lock = threading.Event()
    loser_checked_contention = threading.Event()
    lock_guard = threading.Lock()
    first_locker_assigned = False

    class _CoordinatedUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_claim = tx.claim_next_pending_listing
                orig_lock = tx.lock_and_load_seller

                def _synced_claim():
                    claimed = orig_claim()
                    assert claimed is not None
                    claim_barrier.wait(timeout=5.0)
                    return claimed

                def _synced_lock(seller_id: str):
                    nonlocal first_locker_assigned
                    with lock_guard:
                        is_first = not first_locker_assigned
                        if is_first:
                            first_locker_assigned = True
                    if is_first:
                        seller = orig_lock(seller_id)
                        winner_holding_lock.set()
                        assert loser_checked_contention.wait(timeout=5.0)
                        return seller
                    assert winner_holding_lock.wait(timeout=5.0)
                    try:
                        return orig_lock(seller_id)
                    finally:
                        loser_checked_contention.set()

                tx.claim_next_pending_listing = _synced_claim  # type: ignore[method-assign]
                tx.lock_and_load_seller = _synced_lock  # type: ignore[method-assign]
                yield tx

    worker_engine = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    try:
        coordinated_service = AutomatedModerationService(
            _CoordinatedUoW(worker_engine),
            contention_defer_ms=lambda: 120,
        )
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(coordinated_service.process_next_pending) for _ in range(2)]
            first_wave = [f.result(timeout=10.0) for f in futures]

        statuses = {r.status for r in first_wave}
        assert statuses == {
            ModerationPassStatus.PROCESSED,
            ModerationPassStatus.DEFERRED_CONTENTION,
        }

        winner = next(r for r in first_wave if r.status is ModerationPassStatus.PROCESSED)
        loser = next(r for r in first_wave if r.status is ModerationPassStatus.DEFERRED_CONTENTION)
        assert winner.listing_status is ListingStatus.PUBLISHED
        assert loser.listing_id is not None

        # Loser was rolled back cleanly with zero failure-budget charge and deferred.
        loser_before_retry = _load(clean_db_engine, loser.listing_id)
        assert loser_before_retry.status is ListingStatus.PENDING
        assert loser_before_retry.automated_outcome is None
        assert loser_before_retry.failure_count == 0
        assert loser_before_retry.next_attempt_at is not None

        # Wait past the 120ms deferral and process the deferred listing normally.
        time.sleep(0.18)
        plain_service = AutomatedModerationService(
            PostgresAutomatedModerationUnitOfWork(worker_engine)
        )
        second_wave = plain_service.process_next_pending()
        assert second_wave.status is ModerationPassStatus.PROCESSED
        assert second_wave.listing_id == loser.listing_id
        assert second_wave.listing_status is ListingStatus.AUTO_REJECTED

        rec_1 = _load(clean_db_engine, id_1)
        rec_2 = _load(clean_db_engine, id_2)
        final_statuses = sorted([rec_1.status.value, rec_2.status.value])
        assert final_statuses == ["auto_rejected", "published"]

        rejected_rec = rec_1 if rec_1.status is ListingStatus.AUTO_REJECTED else rec_2
        approved_rec = rec_1 if rec_1.status is ListingStatus.PUBLISHED else rec_2
        assert rejected_rec.automated_reasons is not None
        assert rejected_rec.automated_reasons[0]["rule_id"] == "R3"
        assert rejected_rec.automated_reasons[0]["detail"]["duplicate_listing_id"] == str(
            approved_rec.id
        )
    finally:
        worker_engine.dispose()


def test_duplicate_lookup_observes_previously_committed_winner_under_read_committed(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    """Even when Worker B opens its transaction and claims L2 BEFORE Worker A commits L1,
    Worker B's fresh duplicate SELECT after acquiring the seller lock observes L1."""
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = datetime.now(UTC)
    id_1 = _seed_pending(
        clean_db_engine,
        seller_id="s-1001",
        title="Same Phone",
        description="Same Description",
        price_vnd=6_000_000,
        created_at=now - timedelta(seconds=10),
    )
    id_2 = _seed_pending(
        clean_db_engine,
        seller_id="s-1001",
        title="Same Phone",
        description="Same Description",
        price_vnd=6_000_000,
        created_at=now - timedelta(seconds=5),
    )

    eng1 = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    eng2 = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    try:
        with eng1.connect() as conn1, conn1.begin():
            tx1 = PostgresAutomatedModerationTransaction(conn1)
            claimed_1 = tx1.claim_next_pending_listing()
            assert claimed_1 is not None and claimed_1.listing.id == id_1

            # Worker B starts its READ COMMITTED tx and claims id_2 BEFORE Worker A commits.
            with eng2.connect() as conn2, conn2.begin():
                tx2 = PostgresAutomatedModerationTransaction(conn2)
                claimed_2 = tx2.claim_next_pending_listing()
                assert claimed_2 is not None and claimed_2.listing.id == id_2

                # Worker A acquires seller lock, approves id_1, and commits.
                tx1.lock_and_load_seller("s-1001")
                assert (
                    tx1.persist_automated_decision(
                        listing_id=id_1,
                        expected_retry_generation=claimed_1.retry_generation,
                        target_status=ListingStatus.AUTO_APPROVED,
                        outcome=AutomatedOutcome.APPROVED,
                        reasons=[{"rule_id": "R4", "message": "trusted"}],
                    )
                    is not None
                )
                conn1.commit()

                # Now Worker B acquires seller lock and runs its fresh duplicate SELECT.
                tx2.lock_and_load_seller("s-1001")
                dup_check = tx2.find_active_duplicates(
                    exclude_listing_id=id_2,
                    identity=claimed_2.listing.duplicate_identity,
                )
                assert dup_check.checked is True
                assert len(dup_check.candidates) == 1
                assert dup_check.candidates[0].listing_id == id_1
                assert dup_check.candidates[0].status is ListingStatus.AUTO_APPROVED
    finally:
        eng1.dispose()
        eng2.dispose()


# ---------------------------------------------------------------------------
# 4. Contention rollback, missing facts / failures, ambiguous commit, overwrite guards
# ---------------------------------------------------------------------------


def test_seller_lock_contention_rolls_back_and_preserves_failure_budget(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_pending(clean_db_engine, seller_id="s-1002", title="Contended phone")

    holder_engine = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    worker_engine = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    try:
        with holder_engine.connect() as holder_conn, holder_conn.begin():
            holder_conn.execute(
                select(sellers_table.c.id)
                .where(sellers_table.c.id == "s-1002")
                .with_for_update(key_share=True)
            ).one()

            service = AutomatedModerationService(
                PostgresAutomatedModerationUnitOfWork(worker_engine),
                contention_defer_ms=lambda: 200,
            )
            result = service.process_next_pending()
            assert result.status is ModerationPassStatus.DEFERRED_CONTENTION
            assert result.listing_id == listing_id
            assert result.defer_ms == 200

            # Immediately polling again returns IDLE because next_attempt_at is in the future.
            assert service.process_next_pending().status is ModerationPassStatus.IDLE

        rec = _load(clean_db_engine, listing_id)
        assert rec.status is ListingStatus.PENDING
        assert rec.automated_outcome is None
        assert rec.automated_reasons is None
        assert rec.automated_decided_at is None
        assert rec.failure_count == 0
        assert rec.last_error_code is None
        assert rec.last_failed_at is None
        assert rec.processing_blocked_at is None
        assert rec.next_attempt_at is not None
    finally:
        holder_engine.dispose()
        worker_engine.dispose()


def test_missing_facts_and_mid_tx_failures_produce_no_partial_results(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_pending(clean_db_engine, seller_id="s-1002", title="Clean phone")

    # (a) Missing global R1 facts are systemic; no arbitrary listing is charged.
    with clean_db_engine.begin() as conn:
        conn.execute(delete(banned_keywords_table))

    service = AutomatedModerationService(
        PostgresAutomatedModerationUnitOfWork(clean_db_engine),
    )
    with pytest.raises(DatabaseInternalError):
        service.process_next_pending()

    rec = _load(clean_db_engine, listing_id)
    assert rec.status is ListingStatus.PENDING
    assert rec.automated_outcome is None
    assert rec.automated_reasons is None
    assert rec.automated_decided_at is None
    assert rec.next_attempt_at is None
    assert rec.failure_count == 0
    assert rec.last_failed_at is None

    # Restore reference data and make listing immediately eligible again.
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    with clean_db_engine.begin() as conn:
        conn.execute(
            update(listings_table)
            .where(listings_table.c.id == listing_id)
            .values(next_attempt_at=None)
        )

    # (b) Confirmed pre-commit rollback after guarded UPDATE executes -> zero partial writes.
    class _FailingAfterPersistUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_persist = tx.persist_automated_decision

                def _persist_then_fail(**kwargs):
                    persisted = orig_persist(**kwargs)
                    assert persisted is not None
                    raise RuntimeError("Simulated crash before commit")

                tx.persist_automated_decision = _persist_then_fail  # type: ignore[method-assign]
                yield tx

    failing_service = AutomatedModerationService(
        _FailingAfterPersistUoW(clean_db_engine),
    )
    with pytest.raises(RuntimeError, match="Simulated crash before commit"):
        failing_service.process_next_pending()

    rec_after_rollback = _load(clean_db_engine, listing_id)
    assert rec_after_rollback.status is ListingStatus.PENDING
    assert rec_after_rollback.automated_outcome is None
    assert rec_after_rollback.automated_reasons is None
    assert rec_after_rollback.automated_decided_at is None


def test_ambiguous_commit_resolved_safely_on_subsequent_attempt(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_pending(clean_db_engine, seller_id="s-1002", title="Ambiguous commit phone")

    class _AmbiguousCommitUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                yield tx
            # PostgreSQL already committed cleanly; simulate TCP drop reading COMMIT ack.
            raise DatabaseUnavailableError()

    ambiguous_service = AutomatedModerationService(_AmbiguousCommitUoW(clean_db_engine))
    with pytest.raises(DatabaseUnavailableError):
        ambiguous_service.process_next_pending()

    committed_rec = _load(clean_db_engine, listing_id)
    assert committed_rec.status is ListingStatus.AUTO_APPROVED
    original_decided_at = committed_rec.automated_decided_at

    # Subsequent healthy worker attempt sees no pending work and never overwrites the decision.
    healthy_service = AutomatedModerationService(
        PostgresAutomatedModerationUnitOfWork(clean_db_engine)
    )
    assert healthy_service.process_next_pending().status is ModerationPassStatus.IDLE
    after_rec = _load(clean_db_engine, listing_id)
    assert after_rec.status is ListingStatus.AUTO_APPROVED
    assert after_rec.automated_decided_at == original_decided_at


def test_existing_decisions_and_guarded_conditions_cannot_be_overwritten(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = datetime.now(UTC)

    decided_id = _seed_pending(
        clean_db_engine,
        status=ListingStatus.AUTO_APPROVED,
        automated_outcome=AutomatedOutcome.APPROVED,
        automated_reasons=[{"rule_id": "DEFAULT", "message": "Already approved"}],
        automated_decided_at=now - timedelta(minutes=1),
    )
    stale_gen_id = _seed_pending(clean_db_engine, retry_generation=2)
    blocked_id = _seed_pending(clean_db_engine, processing_blocked_at=now)
    deferred_id = _seed_pending(clean_db_engine, next_attempt_at=now + timedelta(minutes=5))

    with clean_db_engine.begin() as conn:
        tx = PostgresAutomatedModerationTransaction(conn)
        assert (
            tx.persist_automated_decision(
                listing_id=decided_id,
                expected_retry_generation=0,
                target_status=ListingStatus.AUTO_REJECTED,
                outcome=AutomatedOutcome.REJECTED,
                reasons=[{"rule_id": "R1", "message": "Attempted overwrite"}],
            )
            is None
        )
        assert (
            tx.persist_automated_decision(
                listing_id=stale_gen_id,
                expected_retry_generation=1,
                target_status=ListingStatus.AUTO_APPROVED,
                outcome=AutomatedOutcome.APPROVED,
                reasons=[{"rule_id": "DEFAULT", "message": "Stale generation"}],
            )
            is None
        )
        assert (
            tx.persist_automated_decision(
                listing_id=blocked_id,
                expected_retry_generation=0,
                target_status=ListingStatus.AUTO_APPROVED,
                outcome=AutomatedOutcome.APPROVED,
                reasons=[{"rule_id": "DEFAULT", "message": "Blocked row"}],
            )
            is None
        )
        assert (
            tx.persist_automated_decision(
                listing_id=deferred_id,
                expected_retry_generation=0,
                target_status=ListingStatus.AUTO_APPROVED,
                outcome=AutomatedOutcome.APPROVED,
                reasons=[{"rule_id": "DEFAULT", "message": "Deferred row"}],
            )
            is None
        )

    uow = PostgresAutomatedModerationUnitOfWork(clean_db_engine)
    # Post-rollback defer must never overwrite committed, stale-generation, blocked,
    # or already future-scheduled listings (must not shorten a newer retry schedule).
    assert (
        uow.defer_pending_listing(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=decided_id, expected_retry_generation=0, defer_ms=200
        )
        is False
    )
    assert (
        uow.defer_pending_listing(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=stale_gen_id, expected_retry_generation=1, defer_ms=200
        )
        is False
    )
    assert (
        uow.defer_pending_listing(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=blocked_id, expected_retry_generation=0, defer_ms=200
        )
        is False
    )
    original_future_next_attempt = _load(clean_db_engine, deferred_id).next_attempt_at
    assert (
        uow.defer_pending_listing(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=deferred_id, expected_retry_generation=0, defer_ms=200
        )
        is False
    )
    assert _load(clean_db_engine, deferred_id).next_attempt_at == original_future_next_attempt

    rec = _load(clean_db_engine, decided_id)
    assert rec.status is ListingStatus.AUTO_APPROVED
    assert rec.automated_reasons == [{"rule_id": "DEFAULT", "message": "Already approved"}]
    assert _load(clean_db_engine, stale_gen_id).status is ListingStatus.PENDING
    assert _load(clean_db_engine, blocked_id).status is ListingStatus.PENDING
    assert _load(clean_db_engine, deferred_id).status is ListingStatus.PENDING


def test_blocked_and_deferred_not_claimed_and_due_retries_not_starved(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = datetime.now(UTC)

    blocked_id = _seed_pending(
        clean_db_engine,
        title="Blocked old",
        created_at=now - timedelta(minutes=10),
        processing_blocked_at=now - timedelta(minutes=5),
    )
    future_id = _seed_pending(
        clean_db_engine,
        title="Deferred future",
        created_at=now - timedelta(minutes=9),
        next_attempt_at=now + timedelta(minutes=5),
    )
    # Older due retry must NOT be starved behind a newer fresh listing (next_attempt_at IS NULL).
    due_retry_id = _seed_pending(
        clean_db_engine,
        title="Due retry older",
        created_at=now - timedelta(minutes=5),
        next_attempt_at=now - timedelta(seconds=1),
    )
    fresh_newer_id = _seed_pending(
        clean_db_engine,
        title="Fresh newer",
        created_at=now - timedelta(minutes=1),
        next_attempt_at=None,
    )

    service = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(clean_db_engine))
    first = service.process_next_pending()
    second = service.process_next_pending()
    third = service.process_next_pending()

    assert first.listing_id == due_retry_id
    assert second.listing_id == fresh_newer_id
    assert third.status is ModerationPassStatus.IDLE

    assert _load(clean_db_engine, blocked_id).status is ListingStatus.PENDING
    assert _load(clean_db_engine, future_id).status is ListingStatus.PENDING


# ---------------------------------------------------------------------------
# 5. End-to-end worker pool polling, connection budget, and SIGTERM shutdown
# ---------------------------------------------------------------------------


def test_worker_pool_polls_processes_batch_and_shuts_down_cleanly(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = _bootstrap(database_url, seed_dir, alembic_ini_path)
    worker_settings = _settings_for(
        database_url,
        seed_dir,
        alembic_ini_path,
        worker_concurrency=2,
        worker_poll_interval_ms=40,
    )
    worker_engine = create_worker_engine(worker_settings)
    assert worker_engine.pool.size() == 2
    assert worker_engine.pool._max_overflow == 0

    app = create_app(settings=settings)
    pool = ModerationWorkerPool(
        AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(worker_engine)),
        concurrency=2,
        poll_interval_ms=40,
    )
    pool.start()
    try:
        with TestClient(app) as client:
            r_trusted = client.post(
                "/v1/listings",
                json={
                    "seller_id": "s-1001",
                    "category_id": "c-phones",
                    "title": "Trusted phone",
                    "description": "Clean",
                    "price_vnd": 6_000_000,
                },
            )
            r_dup = client.post(
                "/v1/listings",
                json={
                    "seller_id": "s-1001",
                    "category_id": "c-phones",
                    "title": "Trusted phone",
                    "description": "Clean",
                    "price_vnd": 6_000_000,
                },
            )
            r_r1 = client.post(
                "/v1/listings",
                json={
                    "seller_id": "s-1002",
                    "category_id": "c-phones",
                    "title": "Replica phone",
                    "description": "Clean",
                    "price_vnd": 6_000_000,
                },
            )
            r_escalate = client.post(
                "/v1/listings",
                json={
                    "seller_id": "s-1004",
                    "category_id": "c-phones",
                    "title": "Unverified seller phone",
                    "description": "Clean",
                    "price_vnd": 6_000_000,
                },
            )
            assert all(r.status_code == 202 for r in (r_trusted, r_dup, r_r1, r_escalate))
            ids = [r.json()["id"] for r in (r_trusted, r_dup, r_r1, r_escalate)]

            deadline = time.monotonic() + 5.0
            snapshots: dict[str, dict] = {}
            while time.monotonic() < deadline:
                snapshots = {lid: client.get(f"/v1/listings/{lid}").json() for lid in ids}
                if all(item["status"] != "pending" for item in snapshots.values()):
                    break
                time.sleep(0.05)

            assert all(item["status"] != "pending" for item in snapshots.values())
            pair_statuses = sorted(
                [snapshots[ids[0]]["status"], snapshots[ids[1]]["status"]]
            )
            assert pair_statuses == ["auto_rejected", "published"]
            assert snapshots[ids[2]]["status"] == "auto_rejected"
            assert snapshots[ids[3]]["status"] == "needs_human"
    finally:
        assert pool.stop(timeout=5.0) is True
        worker_engine.dispose()


def test_worker_cli_handles_sigterm_gracefully(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_pending(clean_db_engine, seller_id="s-1002", title="SIGTERM test phone")

    env = os.environ.copy()
    env.update(
        {
            "DATABASE_URL": database_url,
            "WORKER_CONCURRENCY": "2",
            "WORKER_POLL_INTERVAL_MS": "50",
        }
    )
    proc = subprocess.Popen(
        [sys.executable, "-m", "listing_moderation.adapters.inbound.worker"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if _load(clean_db_engine, listing_id).status is ListingStatus.PUBLISHED:
                break
            time.sleep(0.05)
        rec = _load(clean_db_engine, listing_id)
        assert rec.status is ListingStatus.PUBLISHED
        assert rec.published_at is not None

        # Verify worker DB session timeouts via active or clean process termination.
        proc.send_signal(signal.SIGTERM)
        exit_code = proc.wait(timeout=5.0)
        assert exit_code == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5.0)


def test_worker_engine_reuses_database_timeout_settings(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    worker_engine = create_worker_engine(settings)
    try:
        with worker_engine.connect() as conn:
            lock_timeout = conn.execute(text("SHOW lock_timeout")).scalar_one()
            statement_timeout = conn.execute(text("SHOW statement_timeout")).scalar_one()
            idle_timeout = conn.execute(
                text("SHOW idle_in_transaction_session_timeout")
            ).scalar_one()
        assert lock_timeout == "2s"
        assert statement_timeout == "5s"
        assert idle_timeout == "15s"
    finally:
        worker_engine.dispose()
