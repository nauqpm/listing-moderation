from __future__ import annotations

import threading
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.dialects import postgresql

from listing_moderation.adapters.inbound.http.app import create_app
from listing_moderation.adapters.inbound.http.schemas import ListingResponse, ReasonResponse
from listing_moderation.adapters.outbound.postgres.moderation import (
    build_active_duplicates_query,
    build_lock_listing_for_human_decision_query,
    build_lock_seller_for_approval_query,
    build_persist_human_decision_query,
)
from listing_moderation.application.errors import (
    DatabaseInternalError,
    DatabaseUnavailableError,
)
from listing_moderation.application.health import HealthService
from listing_moderation.application.moderation import (
    DuplicateActiveListingError,
    HumanModerationService,
    InvalidListingStatusError,
    ListingNotFoundForDecisionError,
    ResolveHumanDecisionCommand,
)
from listing_moderation.application.ports import LockedListingForHumanDecision
from listing_moderation.domain.listings import (
    AutomatedOutcome,
    DuplicateIdentity,
    HumanOutcome,
    ListingStatus,
    ListingView,
)
from listing_moderation.domain.moderation import (
    ActiveDuplicateCandidate,
    DuplicateCheckResult,
    DuplicateCheckUnavailableError,
    ModerationFactError,
    ModerationListingInput,
    build_human_decision_reason,
)

pytestmark = pytest.mark.unit

_T0 = datetime(2026, 4, 1, 10, 0, 0, tzinfo=UTC)
_T1 = datetime(2026, 4, 1, 10, 5, 0, tzinfo=UTC)
_T2 = datetime(2026, 4, 1, 10, 10, 0, tzinfo=UTC)


def _compile_pg(stmt: Any) -> str:
    return str(stmt.compile(dialect=postgresql.dialect()))


def _make_listing_input(listing_id: UUID | None = None) -> ModerationListingInput:
    return ModerationListingInput(
        id=listing_id or uuid4(),
        seller_id="s-1004",
        category_id="c-phones",
        title="iPhone 15 Pro",
        description="Clean phone",
        price_vnd=6_000_000,
    )


def _make_locked(
    listing: ModerationListingInput | None = None,
    *,
    status: ListingStatus = ListingStatus.NEEDS_HUMAN,
    automated_outcome: AutomatedOutcome | None = AutomatedOutcome.ESCALATED,
    has_automated_reasons: bool = True,
    has_automated_decided_at: bool = True,
    has_human_decision: bool = False,
    has_lifecycle_timestamps: bool = False,
) -> LockedListingForHumanDecision:
    return LockedListingForHumanDecision(
        listing=listing or _make_listing_input(),
        status=status,
        automated_outcome=automated_outcome,
        has_automated_reasons=has_automated_reasons,
        has_automated_decided_at=has_automated_decided_at,
        has_human_decision=has_human_decision,
        has_lifecycle_timestamps=has_lifecycle_timestamps,
    )


def _make_resolved_view(
    listing: ModerationListingInput,
    *,
    outcome: HumanOutcome,
    reasons: list[dict[str, Any]],
) -> ListingView:
    return ListingView(
        id=listing.id,
        seller_id=listing.seller_id,
        category_id=listing.category_id,
        title=listing.title,
        description=listing.description,
        price_vnd=listing.price_vnd,
        status=(
            ListingStatus.PUBLISHED
            if outcome is HumanOutcome.APPROVED
            else ListingStatus.REJECTED
        ),
        created_at=_T0,
        automated_outcome=AutomatedOutcome.ESCALATED,
        automated_reasons=[{"rule_id": "R5", "message": "Unverified seller"}],
        automated_decided_at=_T1,
        human_outcome=outcome,
        human_reasons=reasons,
        human_decided_at=_T2,
    )


class _FakeHumanTx:
    def __init__(
        self,
        *,
        locked: LockedListingForHumanDecision | None,
        duplicate_check: DuplicateCheckResult | None = None,
        persist_returns_none: bool = False,
        events: list[str],
    ) -> None:
        self._locked = locked
        self._duplicate_check = duplicate_check or DuplicateCheckResult.no_match()
        self._persist_returns_none = persist_returns_none
        self.events = events
        self.persisted_reasons: list[dict[str, Any]] | None = None
        self.persisted_outcome: HumanOutcome | None = None

    def lock_listing_for_human_decision(
        self, listing_id: UUID
    ) -> LockedListingForHumanDecision | None:
        self.events.append(f"lock_listing:{listing_id}")
        return self._locked

    def lock_seller_for_approval(self, seller_id: str) -> None:
        self.events.append(f"lock_seller:{seller_id}")

    def find_active_duplicates(
        self,
        *,
        exclude_listing_id: UUID,
        identity: DuplicateIdentity,
    ) -> DuplicateCheckResult:
        self.events.append(f"find_duplicates:{exclude_listing_id}:{identity.seller_id}")
        return self._duplicate_check

    def persist_human_decision(
        self,
        *,
        listing_id: UUID,
        outcome: HumanOutcome,
        reasons: list[dict[str, Any]],
    ) -> ListingView | None:
        self.events.append(f"persist:{outcome.value}")
        self.persisted_outcome = outcome
        self.persisted_reasons = reasons
        if self._persist_returns_none or self._locked is None:
            return None
        return _make_resolved_view(self._locked.listing, outcome=outcome, reasons=reasons)


class _FakeHumanUoW:
    def __init__(
        self,
        *,
        locked: LockedListingForHumanDecision | None,
        duplicate_check: DuplicateCheckResult | None = None,
        persist_returns_none: bool = False,
        fail_on_commit: Exception | None = None,
    ) -> None:
        self.events: list[str] = []
        self.tx = _FakeHumanTx(
            locked=locked,
            duplicate_check=duplicate_check,
            persist_returns_none=persist_returns_none,
            events=self.events,
        )
        self._fail_on_commit = fail_on_commit
        self.committed = False
        self.rolled_back = False

    @contextmanager
    def transaction(self):
        self.events.append("begin")
        try:
            yield self.tx
        except Exception:
            self.rolled_back = True
            self.events.append("rollback")
            raise
        if self._fail_on_commit is not None:
            self.events.append("commit_failed")
            raise self._fail_on_commit
        self.committed = True
        self.events.append("commit")


# ---------------------------------------------------------------------------
# 1. Pure HUMAN reason construction and schema serialization
# ---------------------------------------------------------------------------


def test_build_human_decision_reason_preserves_omitted_vs_empty_note() -> None:
    omitted = build_human_decision_reason(
        outcome=HumanOutcome.APPROVED,
        moderator_id="mod-42",
        note=None,
    )
    assert omitted.to_dict() == {
        "rule_id": "HUMAN",
        "message": "Approved by human moderator.",
        "detail": {"moderator_id": "mod-42"},
    }
    assert "note" not in omitted.to_dict()["detail"]

    empty_note = build_human_decision_reason(
        outcome=HumanOutcome.APPROVED,
        moderator_id="",
        note="",
    )
    assert empty_note.to_dict() == {
        "rule_id": "HUMAN",
        "message": "Approved by human moderator.",
        "detail": {"moderator_id": "", "note": ""},
    }

    rejected = build_human_decision_reason(
        outcome=HumanOutcome.REJECTED,
        moderator_id="mod-99",
        note="Suspicious invoice",
    )
    assert rejected.to_dict() == {
        "rule_id": "HUMAN",
        "message": "Rejected by human moderator.",
        "detail": {"moderator_id": "mod-99", "note": "Suspicious invoice"},
    }

    # Verify compatibility with OpenAPI ReasonResponse and ListingResponse projections.
    for reason in (omitted, empty_note, rejected):
        serialized = ReasonResponse.model_validate(reason.to_dict()).model_dump(mode="json")
        assert serialized == reason.to_dict()

    listing = _make_listing_input()
    view = _make_resolved_view(listing, outcome=HumanOutcome.APPROVED, reasons=[omitted.to_dict()])
    projected = ListingResponse.from_record(view).model_dump(mode="json")
    assert projected["status"] == "published"
    assert projected["decided_at"] == "2026-04-01T10:10:00Z"
    assert projected["decision"] == {
        "outcome": "approved",
        "reasons": [omitted.to_dict()],
    }


def test_build_human_decision_reason_rejects_invalid_inputs() -> None:
    with pytest.raises(ModerationFactError):
        build_human_decision_reason(outcome="approved", moderator_id="m-1")  # type: ignore[arg-type]
    with pytest.raises(ModerationFactError):
        build_human_decision_reason(
            outcome=HumanOutcome.APPROVED,
            moderator_id=123,  # type: ignore[arg-type]
        )
    with pytest.raises(ModerationFactError):
        build_human_decision_reason(
            outcome=HumanOutcome.REJECTED,
            moderator_id="m-1",
            note=456,  # type: ignore[arg-type]
        )


# ---------------------------------------------------------------------------
# 2. PostgreSQL SQL shape assertions (lock modes, non-locking R3, guarded UPDATE)
# ---------------------------------------------------------------------------


def test_human_moderation_queries_compile_expected_lock_modes_and_guards() -> None:
    listing_id = uuid4()
    lock_listing_sql = _compile_pg(build_lock_listing_for_human_decision_query(listing_id))
    assert "FOR UPDATE" in lock_listing_sql
    assert "SKIP LOCKED" not in lock_listing_sql
    assert "NOWAIT" not in lock_listing_sql
    assert "submission_payload" not in lock_listing_sql

    lock_seller_sql = _compile_pg(build_lock_seller_for_approval_query("s-1004"))
    assert "FOR NO KEY UPDATE" in lock_seller_sql
    assert "NOWAIT" not in lock_seller_sql
    assert "SKIP LOCKED" not in lock_seller_sql

    dup_sql = _compile_pg(
        build_active_duplicates_query(
            exclude_listing_id=listing_id,
            identity=_make_listing_input(listing_id).duplicate_identity,
        )
    )
    assert "FOR UPDATE" not in dup_sql
    assert "SKIP LOCKED" not in dup_sql
    assert "ORDER BY listings.id ASC" in dup_sql

    approve_sql = _compile_pg(
        build_persist_human_decision_query(
            listing_id=listing_id,
            outcome=HumanOutcome.APPROVED,
            reasons=[{"rule_id": "HUMAN", "message": "ok", "detail": {"moderator_id": "m"}}],
        )
    )
    assert "published_at=now()" in approve_sql
    assert "human_decided_at=now()" in approve_sql
    assert "listings.automated_outcome =" in approve_sql
    assert "listings.human_outcome IS NULL" in approve_sql
    assert "RETURNING" in approve_sql

    reject_sql = _compile_pg(
        build_persist_human_decision_query(
            listing_id=listing_id,
            outcome=HumanOutcome.REJECTED,
            reasons=[{"rule_id": "HUMAN", "message": "no", "detail": {"moderator_id": "m"}}],
        )
    )
    assert "published_at" not in reject_sql.split("WHERE")[0]
    assert "human_decided_at=now()" in reject_sql
    assert "listings.automated_outcome =" in reject_sql
    assert "listings.human_outcome IS NULL" in reject_sql


# ---------------------------------------------------------------------------
# 3. HumanModerationService orchestration and invariant checks
# ---------------------------------------------------------------------------


def test_human_approval_follows_target_then_seller_lock_order_and_commits() -> None:
    listing = _make_listing_input()
    uow = _FakeHumanUoW(locked=_make_locked(listing))
    service = HumanModerationService(uow)

    result = service.resolve(
        ResolveHumanDecisionCommand(
            listing_id=listing.id,
            outcome=HumanOutcome.APPROVED,
            moderator_id="mod-1",
            note="verified",
        )
    )

    assert uow.committed is True
    assert uow.rolled_back is False
    assert uow.events == [
        "begin",
        f"lock_listing:{listing.id}",
        f"lock_seller:{listing.seller_id}",
        f"find_duplicates:{listing.id}:{listing.seller_id}",
        "persist:approved",
        "commit",
    ]
    assert result.status is ListingStatus.PUBLISHED
    assert result.human_outcome is HumanOutcome.APPROVED
    assert result.human_reasons == [
        {
            "rule_id": "HUMAN",
            "message": "Approved by human moderator.",
            "detail": {"moderator_id": "mod-1", "note": "verified"},
        }
    ]


def test_human_rejection_skips_seller_lock_and_duplicate_lookup() -> None:
    listing = _make_listing_input()
    uow = _FakeHumanUoW(locked=_make_locked(listing))
    service = HumanModerationService(uow)

    result = service.resolve(
        ResolveHumanDecisionCommand(
            listing_id=listing.id,
            outcome=HumanOutcome.REJECTED,
            moderator_id="mod-2",
            note=None,
        )
    )

    assert uow.committed is True
    assert uow.events == [
        "begin",
        f"lock_listing:{listing.id}",
        "persist:rejected",
        "commit",
    ]
    assert result.status is ListingStatus.REJECTED
    assert result.human_outcome is HumanOutcome.REJECTED
    assert result.human_reasons == [
        {
            "rule_id": "HUMAN",
            "message": "Rejected by human moderator.",
            "detail": {"moderator_id": "mod-2"},
        }
    ]


def test_human_decision_raises_not_found_when_listing_absent() -> None:
    uow = _FakeHumanUoW(locked=None)
    service = HumanModerationService(uow)

    with pytest.raises(ListingNotFoundForDecisionError):
        service.resolve(
            ResolveHumanDecisionCommand(
                listing_id=uuid4(),
                outcome=HumanOutcome.APPROVED,
                moderator_id="mod-1",
            )
        )

    assert uow.committed is False
    assert uow.rolled_back is True


@pytest.mark.parametrize(
    "status",
    [
        ListingStatus.PENDING,
        ListingStatus.AUTO_APPROVED,
        ListingStatus.AUTO_REJECTED,
        ListingStatus.PUBLISHED,
        ListingStatus.REJECTED,
        ListingStatus.EXPIRED,
    ],
)
def test_human_decision_rejects_all_non_needs_human_statuses(status: ListingStatus) -> None:
    listing = _make_listing_input()
    uow = _FakeHumanUoW(locked=_make_locked(listing, status=status))
    service = HumanModerationService(uow)

    with pytest.raises(InvalidListingStatusError):
        service.resolve(
            ResolveHumanDecisionCommand(
                listing_id=listing.id,
                outcome=HumanOutcome.APPROVED,
                moderator_id="mod-1",
            )
        )

    assert uow.rolled_back is True
    assert not any(ev.startswith("lock_seller") for ev in uow.events)
    assert not any(ev.startswith("persist") for ev in uow.events)


@pytest.mark.parametrize(
    "overrides",
    [
        {"automated_outcome": None},
        {"automated_outcome": AutomatedOutcome.APPROVED},
        {"automated_outcome": AutomatedOutcome.REJECTED},
        {"has_automated_reasons": False},
        {"has_automated_decided_at": False},
        {"has_human_decision": True},
        {"has_lifecycle_timestamps": True},
    ],
)
def test_human_decision_rejects_invalid_escalation_or_existing_human_result(
    overrides: dict[str, Any],
) -> None:
    listing = _make_listing_input()
    uow = _FakeHumanUoW(locked=_make_locked(listing, **overrides))
    service = HumanModerationService(uow)

    with pytest.raises(InvalidListingStatusError):
        service.resolve(
            ResolveHumanDecisionCommand(
                listing_id=listing.id,
                outcome=HumanOutcome.APPROVED,
                moderator_id="mod-1",
            )
        )

    assert uow.rolled_back is True
    assert not any(ev.startswith("lock_seller") for ev in uow.events)


@pytest.mark.parametrize(
    "active_status",
    [ListingStatus.AUTO_APPROVED, ListingStatus.PUBLISHED],
)
def test_human_approval_conflicts_on_active_duplicate_without_persisting(
    active_status: ListingStatus,
) -> None:
    listing = _make_listing_input()
    dup = ActiveDuplicateCandidate(
        listing_id=uuid4(),
        status=active_status,
        identity=listing.duplicate_identity,
    )
    uow = _FakeHumanUoW(
        locked=_make_locked(listing),
        duplicate_check=DuplicateCheckResult.completed((dup,)),
    )
    service = HumanModerationService(uow)

    with pytest.raises(DuplicateActiveListingError):
        service.resolve(
            ResolveHumanDecisionCommand(
                listing_id=listing.id,
                outcome=HumanOutcome.APPROVED,
                moderator_id="mod-1",
            )
        )

    assert uow.rolled_back is True
    assert not any(ev.startswith("persist") for ev in uow.events)


def test_human_approval_fails_closed_when_duplicate_check_is_unavailable() -> None:
    listing = _make_listing_input()
    uow = _FakeHumanUoW(
        locked=_make_locked(listing),
        duplicate_check=DuplicateCheckResult.unavailable(),
    )
    service = HumanModerationService(uow)

    with pytest.raises(DuplicateCheckUnavailableError):
        service.resolve(
            ResolveHumanDecisionCommand(
                listing_id=listing.id,
                outcome=HumanOutcome.APPROVED,
                moderator_id="mod-1",
            )
        )

    assert uow.rolled_back is True
    assert not any(ev.startswith("persist") for ev in uow.events)


def test_human_decision_raises_conflict_if_guarded_update_returns_none() -> None:
    listing = _make_listing_input()
    uow = _FakeHumanUoW(locked=_make_locked(listing), persist_returns_none=True)
    service = HumanModerationService(uow)

    with pytest.raises(InvalidListingStatusError):
        service.resolve(
            ResolveHumanDecisionCommand(
                listing_id=listing.id,
                outcome=HumanOutcome.REJECTED,
                moderator_id="mod-1",
            )
        )

    assert uow.rolled_back is True


def test_human_decision_propagates_commit_failure_without_returning_success() -> None:
    listing = _make_listing_input()
    uow = _FakeHumanUoW(
        locked=_make_locked(listing),
        fail_on_commit=DatabaseUnavailableError(),
    )
    service = HumanModerationService(uow)

    with pytest.raises(DatabaseUnavailableError):
        service.resolve(
            ResolveHumanDecisionCommand(
                listing_id=listing.id,
                outcome=HumanOutcome.APPROVED,
                moderator_id="mod-1",
            )
        )

    assert uow.committed is False


# ---------------------------------------------------------------------------
# 4. HTTP transport & error mapping for POST /v1/listings/{id}/decision
# ---------------------------------------------------------------------------


class _Ready:
    def is_ready(self) -> bool:
        return True


class _StubHumanService:
    def __init__(self, outcome_or_exc: ListingView | Exception) -> None:
        self._outcome_or_exc = outcome_or_exc
        self.commands: list[ResolveHumanDecisionCommand] = []

    def resolve(self, command: ResolveHumanDecisionCommand) -> ListingView:
        self.commands.append(command)
        if isinstance(self._outcome_or_exc, Exception):
            raise self._outcome_or_exc
        return self._outcome_or_exc


@pytest.mark.parametrize(
    ("exc", "expected_status", "expected_code"),
    [
        (ListingNotFoundForDecisionError(), 404, "listing_not_found"),
        (InvalidListingStatusError(), 409, "invalid_listing_status"),
        (DuplicateActiveListingError(), 409, "duplicate_active_listing"),
        (DatabaseUnavailableError(), 503, "service_unavailable"),
        (DatabaseInternalError(), 500, "internal_error"),
        (DuplicateCheckUnavailableError("secret driver text"), 500, "internal_error"),
    ],
)
def test_http_decision_endpoint_maps_service_errors_without_leakage(
    exc: Exception,
    expected_status: int,
    expected_code: str,
) -> None:
    listing_id = uuid4()
    stub = _StubHumanService(exc)
    app = create_app(
        health_service=HealthService(_Ready()),
        human_decision_service=stub,  # type: ignore[arg-type]
    )
    secret_note = "TOP_SECRET_MODERATOR_NOTE_777"
    with TestClient(app) as client:
        resp = client.post(
            f"/v1/listings/{listing_id}/decision",
            json={"decision": "approve", "moderator_id": "mod-1", "note": secret_note},
        )

    assert resp.status_code == expected_status
    body = resp.json()
    assert set(body.keys()) == {"error"}
    assert body["error"]["code"] == expected_code
    assert secret_note not in resp.text
    assert "secret driver text" not in resp.text
    assert len(stub.commands) == 1
    assert stub.commands[0] == ResolveHumanDecisionCommand(
        listing_id=listing_id,
        outcome=HumanOutcome.APPROVED,
        moderator_id="mod-1",
        note=secret_note,
    )


def test_http_decision_endpoint_preserves_note_semantics_and_rejects_invalid_payloads() -> None:
    listing = _make_listing_input()
    view = _make_resolved_view(
        listing,
        outcome=HumanOutcome.REJECTED,
        reasons=[
            build_human_decision_reason(
                outcome=HumanOutcome.REJECTED,
                moderator_id="",
                note="",
            ).to_dict()
        ],
    )
    stub = _StubHumanService(view)
    app = create_app(
        health_service=HealthService(_Ready()),
        human_decision_service=stub,  # type: ignore[arg-type]
    )

    with TestClient(app) as client:
        ok_empty = client.post(
            f"/v1/listings/{listing.id}/decision",
            content=b'{"decision": "reject", "moderator_id": "", "note": ""}',
        )
        assert ok_empty.status_code == 200
        assert stub.commands[-1].note == ""
        assert stub.commands[-1].moderator_id == ""
        assert ok_empty.json()["decision"]["reasons"][0]["detail"] == {
            "moderator_id": "",
            "note": "",
        }

        ok_omitted = client.post(
            f"/v1/listings/{listing.id}/decision",
            content=b'{"decision": "reject", "moderator_id": "mod-2"}',
        )
        assert ok_omitted.status_code == 200
        assert stub.commands[-1].note is None

        bad_null_note = client.post(
            f"/v1/listings/{listing.id}/decision",
            content=b'{"decision": "approve", "moderator_id": "mod-2", "note": null}',
        )
        assert bad_null_note.status_code == 400
        assert bad_null_note.json()["error"]["code"] == "invalid_request"

        bad_decision = client.post(
            f"/v1/listings/{listing.id}/decision",
            content=b'{"decision": "escalate", "moderator_id": "mod-2"}',
        )
        assert bad_decision.status_code == 400
        assert bad_decision.json()["error"]["code"] == "invalid_request"

        bad_uuid = client.post(
            "/v1/listings/not-a-uuid/decision",
            content=b'{"decision": "approve", "moderator_id": "mod-2"}',
        )
        assert bad_uuid.status_code == 404
        assert bad_uuid.json()["error"]["code"] == "listing_not_found"


def test_http_decision_endpoint_runs_sync_service_off_event_loop() -> None:
    listing = _make_listing_input()
    view = _make_resolved_view(
        listing,
        outcome=HumanOutcome.APPROVED,
        reasons=[
            build_human_decision_reason(
                outcome=HumanOutcome.APPROVED,
                moderator_id="mod-1",
            ).to_dict()
        ],
    )
    observed_threads: list[int] = []

    class _ThreadRecordingService:
        def resolve(self, _command: ResolveHumanDecisionCommand) -> ListingView:
            observed_threads.append(threading.get_ident())
            return view

    app = create_app(
        health_service=HealthService(_Ready()),
        human_decision_service=_ThreadRecordingService(),  # type: ignore[arg-type]
    )
    event_loop_threads: list[int] = []

    @app.get("/_loop_thread")
    async def _loop_thread() -> dict[str, int]:
        tid = threading.get_ident()
        event_loop_threads.append(tid)
        return {"tid": tid}

    with TestClient(app) as client:
        assert client.get("/_loop_thread").status_code == 200
        resp = client.post(
            f"/v1/listings/{listing.id}/decision",
            json={"decision": "approve", "moderator_id": "mod-1"},
        )

    assert resp.status_code == 200
    assert len(event_loop_threads) == 1
    assert len(observed_threads) == 1
    assert observed_threads[0] != event_loop_threads[0]
