from uuid import uuid4

import pytest
from sqlalchemy.dialects import postgresql
from tests.unit.test_expiry_service import _FakeExpiryTx, _FakeExpiryUoW
from tests.unit.test_moderation_worker import (
    _FakeModerationTx,
    _FakeModerationUoW,
    _sample_listing,
)

from listing_moderation.adapters.inbound.cli import operator
from listing_moderation.adapters.outbound.postgres.moderation import build_record_item_failure_query
from listing_moderation.application.errors import DatabaseInternalError, DatabaseUnavailableError
from listing_moderation.application.moderation import AutomatedModerationService
from listing_moderation.application.ports import ClaimedAutoApprovedListing, ClaimedPendingListing
from listing_moderation.domain.listings import ListingStatus
from listing_moderation.domain.moderation import ModerationFactError

pytestmark = pytest.mark.unit


@pytest.mark.parametrize("phase", ["pending", "publication", "immediate", "expiry"])
@pytest.mark.parametrize("error", [RuntimeError, DatabaseInternalError, DatabaseUnavailableError])
def test_unexpected_post_claim_error_does_not_mutate_retry_state(phase, error):
    listing = _sample_listing()
    tx = _FakeModerationTx(
        claimed=ClaimedPendingListing(listing, 0),
        claimed_auto_approved=ClaimedAutoApprovedListing(listing.id, 0),
        persist_error=error("private detail") if phase == "pending" else None,
        publish_persist_error=error("private detail"),
    )
    uow = _FakeModerationUoW(tx)
    service = AutomatedModerationService(uow)
    with pytest.raises(error):
        if phase in ("pending", "immediate"):
            service.process_next_pending()
        elif phase == "expiry":
            from listing_moderation.application.ports import ClaimedExpirableListing

            expiry_uow = _FakeExpiryUoW(_FakeExpiryTx(
                claimed=ClaimedExpirableListing(listing.id, "s-1002", 0),
                persist_error=error("private detail"),
            ))
            AutomatedModerationService(expiry_uow).expire_next_published(ttl_seconds=60)
        else:
            service.recover_next_auto_approved()
    assert not uow.deferred_calls
    assert not uow.deferred_auto_approved_calls
    assert not uow.failure_calls
    if phase == "expiry":
        assert not expiry_uow.failure_calls
        assert not expiry_uow.deferred_published


def test_failure_update_is_atomic_and_observation_guarded():
    stmt = build_record_item_failure_query(
        listing_id=uuid4(), phase=ListingStatus.PENDING,
        expected_retry_generation=2, expected_failure_count=3,
        expected_next_attempt_at=None,
    )
    sql = str(stmt.compile(dialect=postgresql.dialect()))
    assert "failure_count=(listings.failure_count +" in sql
    assert "listings.failure_count =" in sql
    assert "listings.next_attempt_at IS NULL" in sql
    assert "listings.processing_blocked_at IS NULL" in sql
    assert "listings.retry_generation =" in sql
    assert "clock_timestamp()" in sql


@pytest.mark.parametrize("count,delay", [(0, 1000), (1, 2000), (2, 4000), (3, 8000), (4, None)])
def test_confirmed_publication_failure_uses_observed_budget(count, delay):
    listing_id = uuid4()
    tx = _FakeModerationTx(
        claimed=None,
        claimed_auto_approved=ClaimedAutoApprovedListing(listing_id, 7, failure_count=count),
        publish_persist_error=ModerationFactError("private detail"),
    )
    uow = _FakeModerationUoW(tx)
    result = AutomatedModerationService(uow).recover_next_auto_approved()
    assert result.defer_ms == delay
    assert uow.failure_calls == [dict(
        listing_id=listing_id, phase=ListingStatus.AUTO_APPROVED,
        expected_retry_generation=7, expected_failure_count=count,
        expected_next_attempt_at=None, ttl_seconds=None,
    )]


@pytest.mark.parametrize("argv", [
    [], ["requeue"], ["requeue", "--listing-id", "invalid"],
    ["inspect-blocked", "--limit", "0"], ["inspect-blocked", "--limit", "101"],
])
def test_cli_rejects_invalid_arguments_before_opening_database(argv, monkeypatch):
    def unexpected(*args):
        pytest.fail("Invalid input must not open a database connection")
    monkeypatch.setattr(operator, "create_worker_engine", unexpected)
    with pytest.raises(SystemExit) as caught:
        operator.main(argv)
    assert caught.value.code == 2


def test_cli_sanitizes_systemic_error_and_disposes_engine(monkeypatch, capsys):
    class Engine:
        disposed = False

        def dispose(self):
            self.disposed = True

    engine = Engine()

    class Store:
        def __init__(self, engine):
            pass

        def inspect_blocked(self, **kwargs):
            raise DatabaseUnavailableError("secret credentials")

    monkeypatch.setattr(operator, "create_worker_engine", lambda settings: engine)
    monkeypatch.setattr(operator, "PostgresAutomatedModerationUnitOfWork", Store)
    assert operator.main(["inspect-blocked"]) == 1
    assert engine.disposed
    assert "secret" not in capsys.readouterr().err
