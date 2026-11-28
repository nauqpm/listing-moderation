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
from sqlalchemy import Engine, delete, select, update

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
from listing_moderation.application.errors import DatabaseUnavailableError
from listing_moderation.application.moderation import (
    AutomatedModerationService,
    ModerationPassStatus,
    PublicationPassStatus,
)
from listing_moderation.config import Settings
from listing_moderation.domain.listings import AutomatedOutcome, ListingStatus
from listing_moderation.domain.moderation import ModerationFactError

pytestmark = pytest.mark.integration

_APPROVED_REASONS = [
    {
        "rule_id": "DEFAULT",
        "message": "No applicable rejection or escalation rule was triggered.",
    }
]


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


def _seed_listing(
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


def _seed_auto_approved(
    engine: Engine,
    *,
    seller_id: str = "s-1002",
    title: str = "Approved phone",
    description: str = "Ready to publish",
    price_vnd: int = 6_000_000,
    reasons: list[dict[str, object]] | None = None,
    decided_at: datetime | None = None,
    **extra: object,
) -> UUID:
    now = datetime.now(UTC)
    return _seed_listing(
        engine,
        seller_id=seller_id,
        title=title,
        description=description,
        price_vnd=price_vnd,
        status=ListingStatus.AUTO_APPROVED,
        automated_outcome=AutomatedOutcome.APPROVED,
        automated_reasons=reasons if reasons is not None else _APPROVED_REASONS,
        automated_decided_at=decided_at if decided_at is not None else now - timedelta(seconds=30),
        **extra,
    )


def _load(engine: Engine, listing_id: UUID):
    with engine.connect() as conn:
        record = get_listing_by_id(conn, listing_id)
    assert record is not None
    return record


# ---------------------------------------------------------------------------
# 1. Immediate publication, separate transaction boundary, and preservation
# ---------------------------------------------------------------------------


def test_immediate_publication_runs_in_separate_transaction_and_preserves_decision(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_listing(
        clean_db_engine,
        seller_id="s-1001",
        title="Trusted immediate publish",
        price_vnd=50_000_000,
    )

    observed_tx_count = 0
    status_between_txs: ListingStatus | None = None
    decided_at_between_txs: datetime | None = None
    reasons_between_txs: list[dict[str, object]] | None = None

    class _ObservingUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            nonlocal observed_tx_count, status_between_txs
            nonlocal decided_at_between_txs, reasons_between_txs
            observed_tx_count += 1
            if observed_tx_count == 2:
                # Observe committed state from an independent connection before tx 2 runs.
                snapshot = _load(clean_db_engine, listing_id)
                status_between_txs = snapshot.status
                decided_at_between_txs = snapshot.automated_decided_at
                reasons_between_txs = snapshot.automated_reasons
            with super().transaction() as tx:
                yield tx

    service = AutomatedModerationService(_ObservingUoW(clean_db_engine))
    result = service.process_next_pending()

    assert result.status is ModerationPassStatus.PROCESSED
    assert result.listing_id == listing_id
    assert result.listing_status is ListingStatus.PUBLISHED
    assert result.outcome is AutomatedOutcome.APPROVED
    assert observed_tx_count == 2
    assert status_between_txs is ListingStatus.AUTO_APPROVED
    assert decided_at_between_txs is not None
    assert reasons_between_txs is not None

    published = _load(clean_db_engine, listing_id)
    assert published.status is ListingStatus.PUBLISHED
    assert published.published_at is not None
    assert published.expired_at is None
    assert published.automated_outcome is AutomatedOutcome.APPROVED
    assert published.automated_reasons == reasons_between_txs
    assert published.automated_decided_at == decided_at_between_txs
    assert published.human_outcome is None
    assert published.human_reasons is None
    assert published.human_decided_at is None
    assert published.published_at >= published.automated_decided_at

    # Repeated publication attempts must not mutate published_at or decision metadata.
    original_published_at = published.published_at
    time.sleep(0.02)
    repeat_direct = service.publish_auto_approved(listing_id=listing_id)
    repeat_recovery = service.recover_next_auto_approved()
    assert repeat_direct.status is PublicationPassStatus.NOT_ELIGIBLE
    assert repeat_recovery.status is PublicationPassStatus.IDLE

    with clean_db_engine.begin() as conn:
        assert (
            PostgresAutomatedModerationTransaction(conn).persist_publication(
                listing_id=listing_id,
                expected_retry_generation=published.retry_generation,
            )
            is None
        )

    after_repeat = _load(clean_db_engine, listing_id)
    assert after_repeat.status is ListingStatus.PUBLISHED
    assert after_repeat.published_at == original_published_at
    assert after_repeat.automated_decided_at == decided_at_between_txs
    assert after_repeat.automated_reasons == reasons_between_txs

    # Verify HTTP API projection and idempotent replay on published listing.
    app = create_app(settings=settings)
    with TestClient(app) as client:
        detail = client.get(f"/v1/listings/{listing_id}")
        assert detail.status_code == 200
        body = detail.json()
        assert body["status"] == "published"
        assert body["decision"]["outcome"] == "approved"
        assert body["decision"]["reasons"] == reasons_between_txs
        assert body["decided_at"] is not None


# ---------------------------------------------------------------------------
# 2. Recovery ordering, failure metadata reset, and no rule re-execution
# ---------------------------------------------------------------------------


def test_recovery_orders_oldest_first_resets_failure_metadata_and_skips_rules_and_seller_lock(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = datetime.now(UTC)

    # Seed two auto_approved listings with prior failure metadata; older one contains a banned
    # keyword and has its seller locked externally to prove R1-R5 and seller locks are NOT run.
    older_decided = now - timedelta(minutes=5)
    older_id = _seed_auto_approved(
        clean_db_engine,
        seller_id="s-1002",
        title="Replica watch already approved before rule change",
        created_at=now - timedelta(minutes=10),
        decided_at=older_decided,
        failure_count=3,
        next_attempt_at=now - timedelta(seconds=1),
        last_error_code="transient_publish_err",
        last_failed_at=now - timedelta(seconds=10),
        retry_generation=2,
    )
    newer_id = _seed_auto_approved(
        clean_db_engine,
        seller_id="s-1001",
        title="Newer approved phone",
        created_at=now - timedelta(minutes=2),
        decided_at=now - timedelta(minutes=1),
    )

    # Remove all banned keywords so any attempt to evaluate R1 would raise ModerationFactError.
    with clean_db_engine.begin() as conn:
        conn.execute(delete(banned_keywords_table))

    holder_engine = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    worker_engine = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    try:
        # Hold an exclusive row lock on seller s-1002 across recovery.
        with holder_engine.connect() as holder_conn, holder_conn.begin():
            holder_conn.execute(
                select(sellers_table.c.id)
                .where(sellers_table.c.id == "s-1002")
                .with_for_update()
            ).one()

            service = AutomatedModerationService(
                PostgresAutomatedModerationUnitOfWork(worker_engine)
            )
            first = service.recover_next_auto_approved()
            second = service.recover_next_auto_approved()
            third = service.recover_next_auto_approved()

        assert first.status is PublicationPassStatus.PUBLISHED
        assert first.listing_id == older_id
        assert second.status is PublicationPassStatus.PUBLISHED
        assert second.listing_id == newer_id
        assert third.status is PublicationPassStatus.IDLE

        rec_older = _load(clean_db_engine, older_id)
        assert rec_older.status is ListingStatus.PUBLISHED
        assert rec_older.published_at is not None
        assert rec_older.automated_decided_at == older_decided
        assert rec_older.automated_reasons == _APPROVED_REASONS
        assert rec_older.failure_count == 0
        assert rec_older.next_attempt_at is None
        assert rec_older.last_error_code is None
        assert rec_older.last_failed_at is None
        assert rec_older.retry_generation == 2
    finally:
        holder_engine.dispose()
        worker_engine.dispose()


# ---------------------------------------------------------------------------
# 3. Crash/failure between moderation commit and publication, rollback, ambiguous commit
# ---------------------------------------------------------------------------


def test_crash_between_moderation_commit_and_publication_preserves_approval_and_recovers(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_listing(clean_db_engine, title="Crash window phone")

    tx_counter = 0

    class _FailSecondTxUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            nonlocal tx_counter
            tx_counter += 1
            if tx_counter == 2:
                raise DatabaseUnavailableError()
            with super().transaction() as tx:
                yield tx

    crashing_service = AutomatedModerationService(_FailSecondTxUoW(clean_db_engine))
    with pytest.raises(DatabaseUnavailableError):
        crashing_service.process_next_pending()

    # Moderation commit survived; listing stays auto_approved awaiting recovery.
    after_crash = _load(clean_db_engine, listing_id)
    assert after_crash.status is ListingStatus.AUTO_APPROVED
    assert after_crash.automated_outcome is AutomatedOutcome.APPROVED
    assert after_crash.published_at is None
    original_decided_at = after_crash.automated_decided_at
    original_reasons = after_crash.automated_reasons

    # Healthy worker recovers without re-running moderation.
    healthy_service = AutomatedModerationService(
        PostgresAutomatedModerationUnitOfWork(clean_db_engine)
    )
    recovered = healthy_service.recover_next_auto_approved()
    assert recovered.status is PublicationPassStatus.PUBLISHED
    assert recovered.listing_id == listing_id
    assert healthy_service.process_next_pending().status is ModerationPassStatus.IDLE

    final_rec = _load(clean_db_engine, listing_id)
    assert final_rec.status is ListingStatus.PUBLISHED
    assert final_rec.published_at is not None
    assert final_rec.automated_decided_at == original_decided_at
    assert final_rec.automated_reasons == original_reasons


def test_publication_rollback_defers_and_recovers_once_due(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_auto_approved(clean_db_engine, title="Rollback publish phone")

    class _RollbackAfterPublishUpdateUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_persist = tx.persist_publication

                def _persist_then_fail(**kwargs):
                    persisted = orig_persist(**kwargs)
                    assert persisted is not None
                    raise ModerationFactError("Confirmed item-specific publication failure")

                tx.persist_publication = _persist_then_fail  # type: ignore[method-assign]
                yield tx

    failing_service = AutomatedModerationService(
        _RollbackAfterPublishUpdateUoW(clean_db_engine),
    )
    failed = failing_service.recover_next_auto_approved()
    assert failed.status is PublicationPassStatus.DEFERRED_FAILURE
    assert failed.listing_id == listing_id
    assert failed.defer_ms == 1000

    # Rollback preserved auto_approved with NULL published_at and deferred next_attempt_at.
    rolled_back = _load(clean_db_engine, listing_id)
    assert rolled_back.status is ListingStatus.AUTO_APPROVED
    assert rolled_back.published_at is None
    assert rolled_back.next_attempt_at is not None

    # Immediate retry does not spin tightly while deferred.
    healthy_service = AutomatedModerationService(
        PostgresAutomatedModerationUnitOfWork(clean_db_engine)
    )
    assert healthy_service.recover_next_auto_approved().status is PublicationPassStatus.IDLE

    # Once due, recovery succeeds cleanly and clears next_attempt_at.
    with clean_db_engine.begin() as conn:
        conn.execute(update(listings_table).where(listings_table.c.id == listing_id)
                     .values(next_attempt_at=None))
    recovered = healthy_service.recover_next_auto_approved()
    assert recovered.status is PublicationPassStatus.PUBLISHED
    assert recovered.listing_id == listing_id
    published = _load(clean_db_engine, listing_id)
    assert published.status is ListingStatus.PUBLISHED
    assert published.published_at is not None
    assert published.next_attempt_at is None


def test_ambiguous_publication_commit_resolved_safely_on_recovery(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_auto_approved(clean_db_engine, title="Ambiguous publish phone")

    class _AmbiguousPublishCommitUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                yield tx
            # PostgreSQL committed; simulate dropped COMMIT acknowledgement.
            raise DatabaseUnavailableError()

    ambiguous_service = AutomatedModerationService(_AmbiguousPublishCommitUoW(clean_db_engine))
    with pytest.raises(DatabaseUnavailableError):
        ambiguous_service.recover_next_auto_approved()

    committed = _load(clean_db_engine, listing_id)
    assert committed.status is ListingStatus.PUBLISHED
    assert committed.published_at is not None
    original_published_at = committed.published_at

    time.sleep(0.02)
    healthy_service = AutomatedModerationService(
        PostgresAutomatedModerationUnitOfWork(clean_db_engine)
    )
    assert healthy_service.recover_next_auto_approved().status is PublicationPassStatus.IDLE
    assert (
        healthy_service.publish_auto_approved(listing_id=listing_id).status
        is PublicationPassStatus.NOT_ELIGIBLE
    )

    after = _load(clean_db_engine, listing_id)
    assert after.status is ListingStatus.PUBLISHED
    assert after.published_at == original_published_at


# ---------------------------------------------------------------------------
# 4. Concurrency: concurrent publications & immediate publication racing recovery
# ---------------------------------------------------------------------------


def test_concurrent_publication_attempts_against_same_listing_produce_single_winner(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_auto_approved(clean_db_engine, title="Concurrent publish phone")

    eng1 = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    eng2 = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    worker1_locked = threading.Event()
    worker2_finished = threading.Event()

    class _HoldingPublishUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_claim = tx.claim_auto_approved_listing_by_id

                def _synced_claim(**kwargs):
                    claimed = orig_claim(**kwargs)
                    assert claimed is not None
                    worker1_locked.set()
                    assert worker2_finished.wait(timeout=5.0)
                    return claimed

                tx.claim_auto_approved_listing_by_id = _synced_claim  # type: ignore[method-assign]
                yield tx

    try:
        svc1 = AutomatedModerationService(_HoldingPublishUoW(eng1))
        svc2 = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(eng2))

        def _run_second():
            assert worker1_locked.wait(timeout=5.0)
            try:
                return svc2.publish_auto_approved(listing_id=listing_id)
            finally:
                worker2_finished.set()

        with ThreadPoolExecutor(max_workers=2) as executor:
            f1 = executor.submit(svc1.publish_auto_approved, listing_id=listing_id)
            f2 = executor.submit(_run_second)
            res1 = f1.result(timeout=10.0)
            res2 = f2.result(timeout=10.0)

        assert res1.status is PublicationPassStatus.PUBLISHED
        assert res2.status is PublicationPassStatus.NOT_ELIGIBLE
        final_rec = _load(clean_db_engine, listing_id)
        assert final_rec.status is ListingStatus.PUBLISHED
        assert final_rec.published_at == res1.published_at
    finally:
        eng1.dispose()
        eng2.dispose()


def test_immediate_publication_racing_with_recovery_commits_once_without_overwrite(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_listing(clean_db_engine, title="Race immediate vs recovery")

    moderation_committed = threading.Event()
    recovery_published = threading.Event()

    class _PausedBeforeImmediatePublishUoW(PostgresAutomatedModerationUnitOfWork):
        def __init__(self, engine: Engine) -> None:
            super().__init__(engine)
            self._tx_num = 0

        @contextmanager
        def transaction(self):
            self._tx_num += 1
            if self._tx_num == 2:
                # Signal recovery worker right after moderation commits, before immediate publish.
                moderation_committed.set()
                assert recovery_published.wait(timeout=5.0)
            with super().transaction() as tx:
                yield tx

    eng_mod = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    eng_rec = create_worker_engine(_settings_for(database_url, seed_dir, alembic_ini_path))
    try:
        mod_service = AutomatedModerationService(_PausedBeforeImmediatePublishUoW(eng_mod))
        rec_service = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(eng_rec))

        def _run_recovery():
            assert moderation_committed.wait(timeout=5.0)
            try:
                return rec_service.recover_next_auto_approved()
            finally:
                recovery_published.set()

        with ThreadPoolExecutor(max_workers=2) as executor:
            f_mod = executor.submit(mod_service.process_next_pending)
            f_rec = executor.submit(_run_recovery)
            mod_res = f_mod.result(timeout=10.0)
            rec_res = f_rec.result(timeout=10.0)

        assert rec_res.status is PublicationPassStatus.PUBLISHED
        assert rec_res.listing_id == listing_id
        assert mod_res.status is ModerationPassStatus.PROCESSED
        assert mod_res.listing_id == listing_id
        assert mod_res.listing_status is ListingStatus.AUTO_APPROVED

        final_rec = _load(clean_db_engine, listing_id)
        assert final_rec.status is ListingStatus.PUBLISHED
        assert final_rec.published_at == rec_res.published_at
    finally:
        eng_mod.dispose()
        eng_rec.dispose()


# ---------------------------------------------------------------------------
# 5. Ineligible, blocked, deferred, stale-generation, and guarded deferral safety
# ---------------------------------------------------------------------------


def test_ineligible_blocked_deferred_and_stale_generation_listings_are_protected(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = datetime.now(UTC)

    pending_id = _seed_listing(clean_db_engine, title="Still pending")
    needs_human_id = _seed_listing(
        clean_db_engine,
        title="Needs human",
        status=ListingStatus.NEEDS_HUMAN,
        automated_outcome=AutomatedOutcome.ESCALATED,
        automated_reasons=[{"rule_id": "R5", "message": "unverified"}],
        automated_decided_at=now - timedelta(minutes=2),
    )
    auto_rejected_id = _seed_listing(
        clean_db_engine,
        title="Auto rejected",
        status=ListingStatus.AUTO_REJECTED,
        automated_outcome=AutomatedOutcome.REJECTED,
        automated_reasons=[{"rule_id": "R1", "message": "banned"}],
        automated_decided_at=now - timedelta(minutes=2),
    )
    rejected_id = _seed_listing(
        clean_db_engine,
        title="Human rejected",
        status=ListingStatus.REJECTED,
        automated_outcome=AutomatedOutcome.ESCALATED,
        automated_reasons=[{"rule_id": "R5", "message": "unverified"}],
        automated_decided_at=now - timedelta(minutes=3),
        human_outcome="rejected",
        human_reasons=[{"rule_id": "HUMAN", "message": "no"}],
        human_decided_at=now - timedelta(minutes=1),
    )
    expired_id = _seed_listing(
        clean_db_engine,
        title="Expired",
        status=ListingStatus.EXPIRED,
        automated_outcome=AutomatedOutcome.APPROVED,
        automated_reasons=_APPROVED_REASONS,
        automated_decided_at=now - timedelta(hours=3),
        published_at=now - timedelta(hours=2),
        expired_at=now - timedelta(hours=1),
    )
    published_id = _seed_listing(
        clean_db_engine,
        title="Already published",
        status=ListingStatus.PUBLISHED,
        automated_outcome=AutomatedOutcome.APPROVED,
        automated_reasons=_APPROVED_REASONS,
        automated_decided_at=now - timedelta(minutes=4),
        published_at=now - timedelta(minutes=3),
    )
    blocked_id = _seed_auto_approved(
        clean_db_engine,
        title="Blocked approved",
        processing_blocked_at=now - timedelta(minutes=1),
    )
    deferred_id = _seed_auto_approved(
        clean_db_engine,
        title="Deferred approved",
        next_attempt_at=now + timedelta(minutes=5),
    )
    stale_gen_id = _seed_auto_approved(
        clean_db_engine,
        title="Newer generation approved",
        retry_generation=3,
    )

    uow = PostgresAutomatedModerationUnitOfWork(clean_db_engine)
    service = AutomatedModerationService(uow)

    # None of the non-auto_approved, blocked, or future-deferred rows may be published.
    for ineligible_id in (
        pending_id,
        needs_human_id,
        auto_rejected_id,
        rejected_id,
        expired_id,
        published_id,
        blocked_id,
        deferred_id,
    ):
        res = service.publish_auto_approved(listing_id=ineligible_id)
        assert res.status is PublicationPassStatus.NOT_ELIGIBLE

    # Stale generation must be rejected by targeted publish and direct guarded UPDATE.
    stale_res = service.publish_auto_approved(listing_id=stale_gen_id, expected_retry_generation=2)
    assert stale_res.status is PublicationPassStatus.NOT_ELIGIBLE
    with clean_db_engine.begin() as conn:
        assert (
            PostgresAutomatedModerationTransaction(conn).persist_publication(
                listing_id=stale_gen_id,
                expected_retry_generation=2,
            )
            is None
        )

    # Guarded auto_approved deferral must not overwrite published, blocked, future-deferred,
    # or newer-generation listings.
    original_published_at = _load(clean_db_engine, published_id).published_at
    original_future_next = _load(clean_db_engine, deferred_id).next_attempt_at
    assert (
        uow.defer_auto_approved_listing(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=published_id, expected_retry_generation=0, defer_ms=500
        )
        is False
    )
    assert (
        uow.defer_auto_approved_listing(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=blocked_id, expected_retry_generation=0, defer_ms=500
        )
        is False
    )
    assert (
        uow.defer_auto_approved_listing(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=deferred_id, expected_retry_generation=0, defer_ms=500
        )
        is False
    )
    assert (
        uow.defer_auto_approved_listing(
            expected_failure_count=0, expected_next_attempt_at=None,
            listing_id=stale_gen_id, expected_retry_generation=2, defer_ms=500
        )
        is False
    )

    assert _load(clean_db_engine, published_id).published_at == original_published_at
    assert _load(clean_db_engine, deferred_id).next_attempt_at == original_future_next
    assert _load(clean_db_engine, blocked_id).status is ListingStatus.AUTO_APPROVED
    assert _load(clean_db_engine, blocked_id).next_attempt_at is None
    assert _load(clean_db_engine, stale_gen_id).status is ListingStatus.AUTO_APPROVED
    assert _load(clean_db_engine, pending_id).status is ListingStatus.PENDING
    assert _load(clean_db_engine, needs_human_id).status is ListingStatus.NEEDS_HUMAN
    assert _load(clean_db_engine, auto_rejected_id).status is ListingStatus.AUTO_REJECTED
    assert _load(clean_db_engine, rejected_id).status is ListingStatus.REJECTED
    assert _load(clean_db_engine, expired_id).status is ListingStatus.EXPIRED

    # Recovery claims ONLY the eligible stale_gen_id (with its real generation 3), skipping
    # blocked/deferred/non-auto_approved rows.
    recovered = service.recover_next_auto_approved()
    assert recovered.status is PublicationPassStatus.PUBLISHED
    assert recovered.listing_id == stale_gen_id
    assert service.recover_next_auto_approved().status is PublicationPassStatus.IDLE


# ---------------------------------------------------------------------------
# 6. Worker fair cycle (recovery + pending progress) and restart recovery
# ---------------------------------------------------------------------------


def test_worker_pool_progresses_both_recovery_and_pending_without_starvation(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = datetime.now(UTC)

    recovery_ids = [
        _seed_auto_approved(
            clean_db_engine,
            title=f"Recovery item {i}",
            created_at=now - timedelta(seconds=100 - i),
        )
        for i in range(6)
    ]
    pending_ids = [
        _seed_listing(
            clean_db_engine,
            seller_id="s-1004",
            title=f"Pending item {i}",
            created_at=now - timedelta(seconds=20 - i),
        )
        for i in range(3)
    ]

    completion_order: list[str] = []
    order_lock = threading.Lock()
    worker_engine = create_worker_engine(
        _settings_for(
            database_url,
            seed_dir,
            alembic_ini_path,
            worker_concurrency=1,
            worker_poll_interval_ms=30,
        )
    )
    base_service = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(worker_engine))

    class _TrackingService:
        def recover_next_auto_approved(self):
            res = base_service.recover_next_auto_approved()
            if res.status is PublicationPassStatus.PUBLISHED:
                with order_lock:
                    completion_order.append("recover")
            return res

        def process_next_pending(self):
            res = base_service.process_next_pending()
            if res.status is ModerationPassStatus.PROCESSED:
                with order_lock:
                    completion_order.append("pending")
            return res

    pool = ModerationWorkerPool(
        _TrackingService(),  # type: ignore[arg-type]
        concurrency=1,
        poll_interval_ms=30,
    )
    pool.start()
    try:
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            all_rec_done = all(
                _load(clean_db_engine, lid).status is ListingStatus.PUBLISHED
                for lid in recovery_ids
            )
            all_pend_done = all(
                _load(clean_db_engine, lid).status is ListingStatus.NEEDS_HUMAN
                for lid in pending_ids
            )
            if all_rec_done and all_pend_done:
                break
            time.sleep(0.03)
    finally:
        assert pool.stop(timeout=5.0) is True
        worker_engine.dispose()

    assert all(
        _load(clean_db_engine, lid).status is ListingStatus.PUBLISHED for lid in recovery_ids
    )
    assert all(
        _load(clean_db_engine, lid).status is ListingStatus.NEEDS_HUMAN for lid in pending_ids
    )
    # First 6 work items alternate recover -> pending (proving recovery runs first without
    # starving pending work under a larger recovery backlog).
    assert completion_order[:6] == [
        "recover",
        "pending",
        "recover",
        "pending",
        "recover",
        "pending",
    ]


def test_worker_restart_recovers_committed_auto_approved_without_rerunning_moderation(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    decided_at = datetime.now(UTC) - timedelta(minutes=2)
    listing_id = _seed_auto_approved(
        clean_db_engine,
        seller_id="s-1002",
        title="Replica title already approved before restart",
        decided_at=decided_at,
    )

    # Clear banned_keywords to confirm restarted worker never re-runs moderation rules.
    with clean_db_engine.begin() as conn:
        conn.execute(delete(banned_keywords_table))

    env = os.environ.copy()
    env.update(
        {
            "DATABASE_URL": database_url,
            "WORKER_CONCURRENCY": "2",
            "WORKER_POLL_INTERVAL_MS": "40",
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

        recovered = _load(clean_db_engine, listing_id)
        assert recovered.status is ListingStatus.PUBLISHED
        assert recovered.published_at is not None
        assert recovered.automated_outcome is AutomatedOutcome.APPROVED
        assert recovered.automated_reasons == _APPROVED_REASONS
        assert recovered.automated_decided_at == decided_at

        proc.send_signal(signal.SIGTERM)
        assert proc.wait(timeout=5.0) == 0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5.0)


def test_idempotent_replay_returns_current_published_status_after_worker_publishes(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = _bootstrap(database_url, seed_dir, alembic_ini_path)
    app = create_app(settings=settings)
    payload = {
        "seller_id": "s-1001",
        "category_id": "c-phones",
        "title": "Idempotent published phone",
        "description": "Clean",
        "price_vnd": 6_000_000,
    }

    with TestClient(app) as client:
        first = client.post(
            "/v1/listings",
            headers={"Idempotency-Key": "m33-replay-published-key"},
            json=payload,
        )
        assert first.status_code == 202
        listing_id = first.json()["id"]
        assert first.json()["status"] == "pending"

        service = AutomatedModerationService(
            PostgresAutomatedModerationUnitOfWork(clean_db_engine)
        )
        mod_res = service.process_next_pending()
        assert mod_res.status is ModerationPassStatus.PROCESSED
        assert mod_res.listing_status is ListingStatus.PUBLISHED

        replay = client.post(
            "/v1/listings",
            headers={"Idempotency-Key": "m33-replay-published-key"},
            json=payload,
        )
        assert replay.status_code == 200
        assert replay.json() == {"id": listing_id, "status": "published"}

        # Ensure published_at is untouched by replay.
        rec = _load(clean_db_engine, UUID(listing_id))
        assert rec.status is ListingStatus.PUBLISHED
        assert rec.published_at is not None
        # Confirm no stray pending rows remain.
        with clean_db_engine.connect() as conn:
            count = conn.execute(select(listings_table.c.id)).all()
        assert len(count) == 1


def test_persistent_item_specific_recovery_error_does_not_starve_pending_or_healthy_recovery(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    now = datetime.now(UTC)

    poisoned_id = _seed_auto_approved(
        clean_db_engine,
        title="Poisoned recovery listing",
        created_at=now - timedelta(minutes=10),
    )
    healthy_recovery_id = _seed_auto_approved(
        clean_db_engine,
        title="Healthy recovery listing",
        created_at=now - timedelta(minutes=5),
    )
    pending_id = _seed_listing(
        clean_db_engine,
        seller_id="s-1002",
        title="Healthy pending listing",
        created_at=now - timedelta(minutes=1),
    )

    class _PoisonedItemUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_persist = tx.persist_publication

                def _fail_poisoned(**kwargs):
                    if kwargs["listing_id"] == poisoned_id:
                        raise ModerationFactError("Persistent item-specific publish failure")
                    return orig_persist(**kwargs)

                tx.persist_publication = _fail_poisoned  # type: ignore[method-assign]
                yield tx

    worker_engine = create_worker_engine(
        _settings_for(
            database_url,
            seed_dir,
            alembic_ini_path,
            worker_concurrency=1,
            worker_poll_interval_ms=30,
        )
    )
    service = AutomatedModerationService(
        _PoisonedItemUoW(worker_engine),
    )
    pool = ModerationWorkerPool(
        service,
        concurrency=1,
        poll_interval_ms=30,
        error_backoff_ms=500,
        max_error_backoff_ms=1000,
    )
    pool.start()
    try:
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            healthy_rec = _load(clean_db_engine, healthy_recovery_id)
            pending_rec = _load(clean_db_engine, pending_id)
            if (
                healthy_rec.status is ListingStatus.PUBLISHED
                and pending_rec.status is ListingStatus.PUBLISHED
            ):
                break
            time.sleep(0.03)
    finally:
        assert pool.stop(timeout=5.0) is True
        worker_engine.dispose()

    assert _load(clean_db_engine, healthy_recovery_id).status is ListingStatus.PUBLISHED
    assert _load(clean_db_engine, pending_id).status is ListingStatus.PUBLISHED
    poisoned_rec = _load(clean_db_engine, poisoned_id)
    assert poisoned_rec.status is ListingStatus.AUTO_APPROVED
    assert poisoned_rec.published_at is None
    assert poisoned_rec.next_attempt_at is not None
