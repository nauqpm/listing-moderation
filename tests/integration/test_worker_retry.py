from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import timedelta
from threading import Barrier
from uuid import uuid4

import pytest
from sqlalchemy import func, update
from tests.integration.test_automated_moderation import _seed_pending
from tests.integration.test_automated_publication import _seed_auto_approved
from tests.integration.test_listing_expiry import _bootstrap, _db_now, _load, _seed_published

from listing_moderation.adapters.inbound.cli import operator
from listing_moderation.adapters.outbound.postgres.moderation import (
    PostgresAutomatedModerationUnitOfWork,
)
from listing_moderation.adapters.outbound.postgres.schema import listings_table
from listing_moderation.application.errors import (
    DatabaseInternalError,
    DatabaseUnavailableError,
    RequeueError,
)
from listing_moderation.application.moderation import AutomatedModerationService
from listing_moderation.domain.listings import ListingStatus
from listing_moderation.domain.moderation import ModerationFactError

pytestmark = pytest.mark.integration
PHASES = [ListingStatus.PENDING, ListingStatus.AUTO_APPROVED, ListingStatus.PUBLISHED]


@pytest.fixture
def retry_engine(clean_db_engine, database_url, seed_dir, alembic_ini_path):
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    return clean_db_engine


def _seed(engine, phase, **extra):
    if phase is ListingStatus.PENDING:
        return _seed_pending(engine, **extra)
    if phase is ListingStatus.AUTO_APPROVED:
        return _seed_auto_approved(engine, **extra)
    return _seed_published(
        engine, published_at=_db_now(engine) - timedelta(seconds=120), **extra,
    )


def _attempt(service, phase):
    if phase is ListingStatus.PENDING:
        return service.process_next_pending()
    if phase is ListingStatus.AUTO_APPROVED:
        return service.recover_next_auto_approved()
    return service.expire_next_published(ttl_seconds=60)


def _record(store, record, **overrides):
    args = dict(
        listing_id=record.id, phase=record.status,
        expected_retry_generation=record.retry_generation,
        expected_failure_count=record.failure_count,
        expected_next_attempt_at=record.next_attempt_at,
        ttl_seconds=60 if record.status is ListingStatus.PUBLISHED else None,
    )
    args.update(overrides)
    return store.record_item_failure(**args)


def _due(engine, listing_id):
    # Move only the schedule; exercise the actual delay calculation without sleeping.
    with engine.begin() as conn:
        conn.execute(update(listings_table).where(listings_table.c.id == listing_id)
                     .values(next_attempt_at=func.now() - timedelta(seconds=1)))


def _failing_uow(engine, phase, error, target=None):
    class FaultUow(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                method = {
                    ListingStatus.PENDING: "persist_automated_decision",
                    ListingStatus.AUTO_APPROVED: "persist_publication",
                    ListingStatus.PUBLISHED: "persist_expiry",
                }[phase]
                original = getattr(tx, method)

                def fail(**kwargs):
                    if target is None or kwargs["listing_id"] == target:
                        # Prove a write made in the processing transaction rolls back.
                        original(**kwargs)
                        raise error
                    return original(**kwargs)

                setattr(tx, method, fail)
                yield tx
    return FaultUow(engine)


@pytest.mark.parametrize("phase", PHASES)
def test_budget_restart_block_and_requeue_preserves_business_state(retry_engine, phase):
    engine = retry_engine
    listing_id = _seed(engine, phase)
    original = _load(engine, listing_id)
    for failure, delay in enumerate([1, 2, 4, 8, None], start=1):
        # Recreate both service and adapter on each attempt (no retry state in memory).
        service = AutomatedModerationService(
            _failing_uow(engine, phase, ModerationFactError("private facts")),
        )
        result = _attempt(service, phase)
        assert result.status.value == "deferred_failure"
        record = _load(engine, listing_id)
        assert record.status is phase
        assert record.failure_count == failure
        assert record.last_error_code == "invalid_item_facts"
        assert record.last_failed_at is not None
        assert record.automated_reasons == original.automated_reasons
        assert record.automated_decided_at == original.automated_decided_at
        assert record.published_at == original.published_at
        if delay is not None:
            seconds = (record.next_attempt_at - record.last_failed_at).total_seconds()
            assert abs(seconds - delay) < 0.05
            assert record.processing_blocked_at is None
            assert _attempt(service, phase).status.value == "idle"
            _due(engine, listing_id)
        else:
            assert record.next_attempt_at is None
            assert record.processing_blocked_at is not None

    store = PostgresAutomatedModerationUnitOfWork(engine)
    blocked = _load(engine, listing_id)
    assert store.inspect_blocked()[0]["id"] == listing_id
    healthy = AutomatedModerationService(store)
    assert _attempt(healthy, phase).status.value == "idle"
    assert store.requeue_blocked(listing_id) == 1
    assert not _record(
        store,
        blocked,
        expected_failure_count=0,
        expected_next_attempt_at=None,
    )  # Delayed failure from pre-requeue generation.
    cleared = _load(engine, listing_id)
    assert cleared.status is phase
    assert cleared.failure_count == 0
    assert cleared.next_attempt_at is None
    assert cleared.last_failed_at is None
    assert cleared.last_error_code is None
    assert cleared.processing_blocked_at is None
    assert cleared.automated_reasons == original.automated_reasons
    assert cleared.published_at == original.published_at
    assert _attempt(healthy, phase).status.value in ("processed", "published")
    assert not _record(store, cleared)  # Successful phase transition wins over old recorder.


@pytest.mark.parametrize("phase", PHASES)
@pytest.mark.parametrize("error", [DatabaseUnavailableError, DatabaseInternalError, RuntimeError])
def test_systemic_and_programming_errors_roll_back_without_charging(retry_engine, phase, error):
    listing_id = _seed(retry_engine, phase)
    service = AutomatedModerationService(_failing_uow(retry_engine, phase, error("private")))
    with pytest.raises(error):
        _attempt(service, phase)
    record = _load(retry_engine, listing_id)
    assert record.status is phase
    assert record.failure_count == 0
    assert record.next_attempt_at is None
    assert record.last_failed_at is None


@pytest.mark.parametrize("phase", PHASES)
def test_observed_failure_and_schedule_guards_reject_stale_updates(retry_engine, phase):
    listing_id = _seed(retry_engine, phase)
    store = PostgresAutomatedModerationUnitOfWork(retry_engine)
    observation = _load(retry_engine, listing_id)
    assert _record(store, observation)
    assert not _record(store, observation)
    _due(retry_engine, listing_id)
    # Even after a newer schedule becomes due, the old count/schedule cannot match.
    assert not _record(store, observation)
    newer = _load(retry_engine, listing_id)
    assert not _record(store, newer, expected_next_attempt_at=None)
    assert _record(store, newer)
    assert _load(retry_engine, listing_id).failure_count == 2


@pytest.mark.parametrize("phase", PHASES)
def test_healthy_same_phase_progresses_while_poison_is_deferred(retry_engine, phase):
    poison = _seed(retry_engine, phase, title="poison")
    healthy = _seed(retry_engine, phase, title="healthy")
    service = AutomatedModerationService(
        _failing_uow(retry_engine, phase, ModerationFactError("private"), target=poison),
    )
    assert _attempt(service, phase).listing_id == poison
    assert _attempt(service, phase).listing_id == healthy
    assert _load(retry_engine, healthy).status is not phase
    assert _load(retry_engine, poison).failure_count == 1


@pytest.mark.parametrize("operation", ["failure", "requeue"])
def test_concurrent_updates_have_one_winner(retry_engine, operation):
    now = _db_now(retry_engine)
    extra = dict(failure_count=5, processing_blocked_at=now) if operation == "requeue" else {}
    listing_id = _seed(retry_engine, ListingStatus.PENDING, **extra)
    observed = _load(retry_engine, listing_id)
    barrier = Barrier(2)

    def attempt():
        # Each call checks out its own connection/transaction from the engine.
        store = PostgresAutomatedModerationUnitOfWork(retry_engine)
        barrier.wait(timeout=5)
        try:
            return bool(store.requeue_blocked(listing_id)) if operation == "requeue" else (
                _record(store, observed)
            )
        except RequeueError:
            return False

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(attempt) for _ in range(2)]
        results = [f.result(timeout=10) for f in futures]
    assert sorted(results) == [False, True]
    final = _load(retry_engine, listing_id)
    assert final.retry_generation == (1 if operation == "requeue" else 0)
    assert final.failure_count == (0 if operation == "requeue" else 1)


@pytest.mark.parametrize("phase", [ListingStatus.AUTO_APPROVED, ListingStatus.PUBLISHED])
def test_blocked_active_work_remains_an_r3_duplicate(retry_engine, phase):
    blocked = _seed(retry_engine, phase, title="identical", description="same",
                    processing_blocked_at=_db_now(retry_engine), failure_count=5)
    candidate = _seed_pending(retry_engine, title="identical", description="same")
    service = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(retry_engine))
    assert service.process_next_pending().listing_id == candidate
    assert _load(retry_engine, candidate).status is ListingStatus.AUTO_REJECTED
    assert _load(retry_engine, candidate).automated_reasons[0]["rule_id"] == "R3"
    assert _load(retry_engine, blocked).status is phase


def test_published_requeue_respects_current_ttl(retry_engine):
    listing_id = _seed(retry_engine, ListingStatus.PUBLISHED,
                       failure_count=5, processing_blocked_at=_db_now(retry_engine))
    store = PostgresAutomatedModerationUnitOfWork(retry_engine)
    assert store.requeue_blocked(listing_id) == 1
    service = AutomatedModerationService(store)
    assert service.recover_next_auto_approved().status.value == "idle"
    assert service.process_next_pending().status.value == "idle"
    assert service.expire_next_published(ttl_seconds=3600).status.value == "idle"
    assert service.expire_next_published(ttl_seconds=60).status.value == "processed"


def test_immediate_publication_failure_charges_only_the_publication_phase(retry_engine):
    listing_id = _seed_pending(retry_engine)
    service = AutomatedModerationService(_failing_uow(
        retry_engine, ListingStatus.AUTO_APPROVED, ModerationFactError("private"),
    ))
    result = service.process_next_pending()
    assert result.listing_status is ListingStatus.AUTO_APPROVED
    approved = _load(retry_engine, listing_id)
    assert approved.automated_outcome.value == "approved"
    assert approved.failure_count == 1
    assert approved.published_at is None
    _due(retry_engine, listing_id)
    healthy = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(retry_engine))
    assert healthy.process_next_pending().status.value == "idle"
    assert healthy.recover_next_auto_approved().status.value == "published"
    published = _load(retry_engine, listing_id)
    assert published.automated_decided_at == approved.automated_decided_at
    assert published.automated_reasons == approved.automated_reasons
    assert published.failure_count == 0


def test_human_published_requeue_preserves_decision_and_publication(retry_engine):
    listing_id = _seed_published(
        retry_engine, published_at=_db_now(retry_engine) - timedelta(seconds=120),
        human_published=True, failure_count=5, processing_blocked_at=_db_now(retry_engine),
    )
    before = _load(retry_engine, listing_id)
    store = PostgresAutomatedModerationUnitOfWork(retry_engine)
    store.requeue_blocked(listing_id)
    after = _load(retry_engine, listing_id)
    assert after.human_outcome == before.human_outcome
    assert after.human_reasons == before.human_reasons
    assert after.human_decided_at == before.human_decided_at
    assert after.automated_reasons == before.automated_reasons
    assert after.published_at == before.published_at
    assert after.status is ListingStatus.PUBLISHED


def test_operator_cli_inspection_rejections_and_exit_codes(retry_engine, monkeypatch, capsys):
    # CLI owns engine disposal; use an independent engine against this isolated fixture DB.
    monkeypatch.setenv("DATABASE_URL", retry_engine.url.render_as_string(hide_password=False))
    listing_id = _seed(retry_engine, ListingStatus.PENDING, failure_count=5,
                       processing_blocked_at=_db_now(retry_engine),
                       last_error_code="invalid_item_facts")
    assert operator.main(["inspect-blocked", "--limit", "1"]) == 0
    output = capsys.readouterr().out
    assert str(listing_id) in output
    assert '"failure_count": 5' in output
    assert operator.main(["requeue", "--listing-id", str(uuid4())]) == 2
    assert operator.main(["requeue", "--listing-id", str(listing_id)]) == 0
    assert operator.main(["requeue", "--listing-id", str(listing_id)]) == 2


def test_inspection_bound_order_and_requeue_preserve_idempotency(retry_engine):
    now = _db_now(retry_engine)
    ids = [_seed(retry_engine, ListingStatus.PENDING, failure_count=5,
                 processing_blocked_at=now, idempotency_key=f"key-{i}",
                 submission_payload={"arbitrary": i}) for i in range(3)]
    store = PostgresAutomatedModerationUnitOfWork(retry_engine)
    assert [row["id"] for row in store.inspect_blocked(limit=2)] == sorted(ids)[:2]
    before = _load(retry_engine, ids[0])
    assert store.requeue_blocked(ids[0]) == 1
    after = _load(retry_engine, ids[0])
    assert after.idempotency_key == before.idempotency_key
    assert after.submission_payload == before.submission_payload
    assert len(store.inspect_blocked()) == 2
    with pytest.raises(ValueError):
        store.inspect_blocked(limit=101)


@pytest.mark.parametrize("phase", [ListingStatus.PENDING, ListingStatus.PUBLISHED])
def test_contention_recorder_cannot_overwrite_a_newer_due_schedule(retry_engine, phase):
    listing_id = _seed(retry_engine, phase)
    observed = _load(retry_engine, listing_id)
    _due(retry_engine, listing_id)
    store = PostgresAutomatedModerationUnitOfWork(retry_engine)
    args = dict(
        listing_id=listing_id, expected_retry_generation=0, defer_ms=200,
        expected_failure_count=observed.failure_count,
        expected_next_attempt_at=observed.next_attempt_at,
    )
    if phase is ListingStatus.PENDING:
        assert not store.defer_pending_listing(**args)
    else:
        assert not store.defer_published_listing(**args, ttl_seconds=60)
    assert _load(retry_engine, listing_id).failure_count == 0


def test_requeue_rejects_blocked_completed_business_phase(retry_engine):
    listing_id = _seed_pending(retry_engine, title="replica")
    store = PostgresAutomatedModerationUnitOfWork(retry_engine)
    AutomatedModerationService(store).process_next_pending()
    with retry_engine.begin() as conn:
        conn.execute(update(listings_table).where(listings_table.c.id == listing_id)
                     .values(processing_blocked_at=func.now(), failure_count=5))
    with pytest.raises(RequeueError):
        store.requeue_blocked(listing_id)
    assert _load(retry_engine, listing_id).status is ListingStatus.AUTO_REJECTED


@pytest.mark.parametrize("phase", PHASES)
def test_ambiguous_commit_uses_persisted_phase_without_recording_failure(retry_engine, phase):
    listing_id = _seed(retry_engine, phase)

    class AmbiguousUow(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                yield tx
            raise DatabaseUnavailableError()

    with pytest.raises(DatabaseUnavailableError):
        _attempt(AutomatedModerationService(AmbiguousUow(retry_engine)), phase)
    committed = _load(retry_engine, listing_id)
    assert committed.status is not phase
    assert committed.failure_count == 0
    assert committed.last_error_code is None
    healthy = AutomatedModerationService(PostgresAutomatedModerationUnitOfWork(retry_engine))
    assert _attempt(healthy, phase).status.value == "idle"
