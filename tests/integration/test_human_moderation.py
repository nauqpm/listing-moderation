from __future__ import annotations

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, select, text, update
from sqlalchemy.exc import OperationalError

from listing_moderation.adapters.inbound.cli.bootstrap import run_bootstrap
from listing_moderation.adapters.inbound.http.app import create_app
from listing_moderation.adapters.outbound.postgres.engine import create_db_engine
from listing_moderation.adapters.outbound.postgres.listings import (
    get_listing_by_id,
    insert_listing,
)
from listing_moderation.adapters.outbound.postgres.moderation import (
    PostgresAutomatedModerationUnitOfWork,
    PostgresHumanModerationTransaction,
    PostgresHumanModerationUnitOfWork,
)
from listing_moderation.adapters.outbound.postgres.schema import listings_table, sellers_table
from listing_moderation.application.errors import DatabaseUnavailableError
from listing_moderation.application.health import HealthService
from listing_moderation.application.moderation import (
    AutomatedModerationService,
    DuplicateActiveListingError,
    HumanModerationService,
    InvalidListingStatusError,
    ModerationPassStatus,
    ResolveHumanDecisionCommand,
)
from listing_moderation.config import Settings
from listing_moderation.domain.listings import (
    AutomatedOutcome,
    HumanOutcome,
    ListingStatus,
)
from listing_moderation.domain.moderation import DuplicateCheckResult

pytestmark = pytest.mark.integration

_ESCALATED_REASONS = [
    {
        "rule_id": "R5",
        "message": "Seller 's-1004' is unverified and requires human review",
        "detail": {"seller_id": "s-1004", "verified": False},
    }
]


class _Ready:
    def is_ready(self) -> bool:
        return True


def _settings_for(
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
    **overrides: Any,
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


def _seed_needs_human(
    engine: Engine,
    *,
    seller_id: str = "s-1004",
    category_id: str = "c-phones",
    title: str = "iPhone 15 Pro 256GB",
    description: str = "Clean phone with box",
    price_vnd: int = 6_000_000,
    created_at: datetime | None = None,
    automated_decided_at: datetime | None = None,
    automated_reasons: list[dict[str, Any]] | None = None,
    **extra: Any,
) -> UUID:
    listing_id = uuid4()
    now = datetime.now(UTC)
    with engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=listing_id,
            seller_id=seller_id,
            category_id=category_id,
            title=title,
            description=description,
            price_vnd=price_vnd,
            status=ListingStatus.NEEDS_HUMAN,
            created_at=created_at or (now - timedelta(minutes=5)),
            automated_outcome=AutomatedOutcome.ESCALATED,
            automated_reasons=automated_reasons or _ESCALATED_REASONS,
            automated_decided_at=automated_decided_at or (now - timedelta(minutes=4)),
            **extra,
        )
    return listing_id


def _load(engine: Engine, listing_id: UUID):
    with engine.connect() as conn:
        record = get_listing_by_id(conn, listing_id)
    assert record is not None
    return record


def _assert_error(resp, *, status_code: int, code: str) -> None:
    assert resp.status_code == status_code
    body = resp.json()
    assert set(body.keys()) == {"error"}
    assert set(body["error"].keys()) == {"code", "message"}
    assert body["error"]["code"] == code
    assert isinstance(body["error"]["message"], str) and body["error"]["message"]


def _wait_until_waiting_lock(engine: Engine, *, query_pattern: str, timeout: float = 5.0) -> None:
    """Poll pg_stat_activity until a backend is blocked on a row lock for query_pattern."""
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
    raise AssertionError(
        f"Timed out waiting for a blocked row lock matching {query_pattern!r}"
    )


# ---------------------------------------------------------------------------
# 1. Approval, rejection, note semantics, preservation of automated results, GETs
# ---------------------------------------------------------------------------


def test_human_approval_and_rejection_commit_atomically_and_project_via_gets(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = _bootstrap(database_url, seed_dir, alembic_ini_path)
    app = create_app(settings=settings)
    base_time = datetime(2026, 4, 1, 10, 0, 0, tzinfo=UTC)

    # Also include a banned keyword + anomalous price to prove R1/R2/R4/R5 are NOT re-run.
    id_approve_note = _seed_needs_human(
        clean_db_engine,
        seller_id="s-1004",
        title="Replica luxury phone",
        price_vnd=99_000_000,
        created_at=base_time,
        automated_decided_at=base_time + timedelta(seconds=10),
    )
    id_approve_omitted = _seed_needs_human(
        clean_db_engine,
        seller_id="s-1004",
        title="Phone omitted note",
        created_at=base_time + timedelta(seconds=1),
        automated_decided_at=base_time + timedelta(seconds=11),
    )
    id_approve_empty = _seed_needs_human(
        clean_db_engine,
        seller_id="s-1004",
        title="Phone empty note",
        created_at=base_time + timedelta(seconds=2),
        automated_decided_at=base_time + timedelta(seconds=12),
    )
    id_reject = _seed_needs_human(
        clean_db_engine,
        seller_id="s-1004",
        title="Phone to reject",
        created_at=base_time + timedelta(seconds=3),
        automated_decided_at=base_time + timedelta(seconds=13),
    )

    with TestClient(app) as client:
        r_app = client.post(
            f"/v1/listings/{id_approve_note}/decision",
            json={"decision": "approve", "moderator_id": "mod-42", "note": "Invoice verified"},
        )
        assert r_app.status_code == 200
        body_app = r_app.json()
        assert body_app["id"] == str(id_approve_note)
        assert body_app["status"] == "published"
        assert body_app["decided_at"] is not None
        assert body_app["decision"] == {
            "outcome": "approved",
            "reasons": [
                {
                    "rule_id": "HUMAN",
                    "message": "Approved by human moderator.",
                    "detail": {"moderator_id": "mod-42", "note": "Invoice verified"},
                }
            ],
        }

        r_omitted = client.post(
            f"/v1/listings/{id_approve_omitted}/decision",
            json={"decision": "approve", "moderator_id": "mod-43"},
        )
        assert r_omitted.status_code == 200
        assert r_omitted.json()["decision"]["reasons"][0]["detail"] == {"moderator_id": "mod-43"}
        assert "note" not in r_omitted.json()["decision"]["reasons"][0]["detail"]

        r_empty = client.post(
            f"/v1/listings/{id_approve_empty}/decision",
            json={"decision": "approve", "moderator_id": "", "note": ""},
        )
        assert r_empty.status_code == 200
        assert r_empty.json()["decision"]["reasons"][0]["detail"] == {
            "moderator_id": "",
            "note": "",
        }

        r_rej = client.post(
            f"/v1/listings/{id_reject}/decision",
            json={"decision": "reject", "moderator_id": "mod-99", "note": "Suspicious photos"},
        )
        assert r_rej.status_code == 200
        body_rej = r_rej.json()
        assert body_rej["status"] == "rejected"
        assert body_rej["decision"] == {
            "outcome": "rejected",
            "reasons": [
                {
                    "rule_id": "HUMAN",
                    "message": "Rejected by human moderator.",
                    "detail": {"moderator_id": "mod-99", "note": "Suspicious photos"},
                }
            ],
        }

        # Verify both GET endpoints project the human phase consistently.
        detail_app = client.get(f"/v1/listings/{id_approve_note}")
        assert detail_app.status_code == 200
        assert detail_app.json() == body_app

        detail_rej = client.get(f"/v1/listings/{id_reject}")
        assert detail_rej.status_code == 200
        assert detail_rej.json() == body_rej

        listed = client.get("/v1/listings?seller_id=s-1004&limit=10")
        assert listed.status_code == 200
        by_id = {item["id"]: item for item in listed.json()["items"]}
        assert by_id[str(id_approve_note)] == body_app
        assert by_id[str(id_reject)] == body_rej

    # Verify DB persistence preserves automated phase and sets published_at only for approval.
    rec_app = _load(clean_db_engine, id_approve_note)
    assert rec_app.status is ListingStatus.PUBLISHED
    assert rec_app.automated_outcome is AutomatedOutcome.ESCALATED
    assert rec_app.automated_reasons == _ESCALATED_REASONS
    assert rec_app.automated_decided_at == base_time + timedelta(seconds=10)
    assert rec_app.human_outcome is HumanOutcome.APPROVED
    assert rec_app.human_decided_at is not None
    assert rec_app.published_at is not None
    assert rec_app.expired_at is None
    assert rec_app.human_decided_at > rec_app.automated_decided_at

    rec_rej = _load(clean_db_engine, id_reject)
    assert rec_rej.status is ListingStatus.REJECTED
    assert rec_rej.automated_outcome is AutomatedOutcome.ESCALATED
    assert rec_rej.automated_reasons == _ESCALATED_REASONS
    assert rec_rej.automated_decided_at == base_time + timedelta(seconds=13)
    assert rec_rej.human_outcome is HumanOutcome.REJECTED
    assert rec_rej.human_decided_at is not None
    assert rec_rej.published_at is None
    assert rec_rej.expired_at is None


# ---------------------------------------------------------------------------
# 2. All ineligible statuses, missing/malformed IDs, invalid requests
# ---------------------------------------------------------------------------


def test_ineligible_statuses_and_invalid_ids_or_payloads_do_not_mutate_listings(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = _bootstrap(database_url, seed_dir, alembic_ini_path)
    app = create_app(settings=settings)
    now = datetime.now(UTC)

    seeded_by_status: dict[ListingStatus, UUID] = {}
    cases: list[tuple[ListingStatus, dict[str, Any]]] = [
        (ListingStatus.PENDING, {"status": ListingStatus.PENDING}),
        (
            ListingStatus.AUTO_APPROVED,
            {
                "status": ListingStatus.AUTO_APPROVED,
                "automated_outcome": AutomatedOutcome.APPROVED,
                "automated_reasons": [{"rule_id": "DEFAULT", "message": "ok"}],
                "automated_decided_at": now - timedelta(minutes=2),
            },
        ),
        (
            ListingStatus.AUTO_REJECTED,
            {
                "status": ListingStatus.AUTO_REJECTED,
                "automated_outcome": AutomatedOutcome.REJECTED,
                "automated_reasons": [{"rule_id": "R1", "message": 'banned "replica"'}],
                "automated_decided_at": now - timedelta(minutes=2),
            },
        ),
        (
            ListingStatus.PUBLISHED,
            {
                "status": ListingStatus.PUBLISHED,
                "automated_outcome": AutomatedOutcome.APPROVED,
                "automated_reasons": [{"rule_id": "DEFAULT", "message": "ok"}],
                "automated_decided_at": now - timedelta(minutes=3),
                "published_at": now - timedelta(minutes=2),
            },
        ),
        (
            ListingStatus.REJECTED,
            {
                "status": ListingStatus.REJECTED,
                "automated_outcome": AutomatedOutcome.ESCALATED,
                "automated_reasons": _ESCALATED_REASONS,
                "automated_decided_at": now - timedelta(minutes=3),
                "human_outcome": HumanOutcome.REJECTED,
                "human_reasons": [
                    {"rule_id": "HUMAN", "message": "Rejected", "detail": {"moderator_id": "m-0"}}
                ],
                "human_decided_at": now - timedelta(minutes=2),
            },
        ),
        (
            ListingStatus.EXPIRED,
            {
                "status": ListingStatus.EXPIRED,
                "automated_outcome": AutomatedOutcome.APPROVED,
                "automated_reasons": [{"rule_id": "DEFAULT", "message": "ok"}],
                "automated_decided_at": now - timedelta(minutes=4),
                "published_at": now - timedelta(minutes=3),
                "expired_at": now - timedelta(minutes=1),
            },
        ),
    ]

    with clean_db_engine.begin() as conn:
        for idx, (st, overrides) in enumerate(cases):
            lid = uuid4()
            insert_listing(
                conn,
                listing_id=lid,
                seller_id="s-1002",
                category_id="c-phones",
                title=f"Ineligible {idx}",
                description="Desc",
                price_vnd=6_000_000 + idx,
                **overrides,
            )
            seeded_by_status[st] = lid

    needs_human_id = _seed_needs_human(clean_db_engine, title="Validatable listing")

    with TestClient(app) as client:
        for st, lid in seeded_by_status.items():
            before = _load(clean_db_engine, lid)
            for action in ("approve", "reject"):
                resp = client.post(
                    f"/v1/listings/{lid}/decision",
                    json={"decision": action, "moderator_id": "mod-1"},
                )
                _assert_error(resp, status_code=409, code="invalid_listing_status")
            assert _load(clean_db_engine, lid) == before, f"Status {st} unexpectedly mutated"

        _assert_error(
            client.post(
                f"/v1/listings/{uuid4()}/decision",
                json={"decision": "approve", "moderator_id": "mod-1"},
            ),
            status_code=404,
            code="listing_not_found",
        )
        _assert_error(
            client.post(
                "/v1/listings/not-a-uuid/decision",
                json={"decision": "approve", "moderator_id": "mod-1"},
            ),
            status_code=404,
            code="listing_not_found",
        )
        _assert_error(
            client.post(
                f"/v1/listings/{needs_human_id}/decision",
                content=b'{"decision": "approve", "moderator_id": "mod-1", "note": null}',
            ),
            status_code=400,
            code="invalid_request",
        )
        assert _load(clean_db_engine, needs_human_id).status is ListingStatus.NEEDS_HUMAN


# ---------------------------------------------------------------------------
# 3. Duplicate approval conflict against auto_approved & published (no mutation)
# ---------------------------------------------------------------------------


def test_duplicate_approval_conflicts_against_active_listings_without_mutation(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = _bootstrap(database_url, seed_dir, alembic_ini_path)
    app = create_app(settings=settings)
    now = datetime.now(UTC)

    # Target 1 conflicts with an auto_approved listing (normalized text match).
    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=uuid4(),
            seller_id="s-1004",
            category_id="c-phones",
            title="  Đie\u0302\u0323n   Thoa\u0323i  Alpha  ",
            description="Máy\tđẹp\n99%",
            price_vnd=6_000_000,
            status=ListingStatus.AUTO_APPROVED,
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=[{"rule_id": "DEFAULT", "message": "ok"}],
            automated_decided_at=now - timedelta(minutes=2),
        )
    target_vs_auto = _seed_needs_human(
        clean_db_engine,
        seller_id="s-1004",
        title="điện thoại alpha",
        description="MÁY ĐẸP 99%",
        price_vnd=6_000_000,
    )

    # Target 2 conflicts with a published listing.
    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=uuid4(),
            seller_id="s-1004",
            category_id="c-phones",
            title="Published Beta",
            description="Same desc",
            price_vnd=7_000_000,
            status=ListingStatus.PUBLISHED,
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=[{"rule_id": "DEFAULT", "message": "ok"}],
            automated_decided_at=now - timedelta(minutes=3),
            published_at=now - timedelta(minutes=2),
        )
    target_vs_pub = _seed_needs_human(
        clean_db_engine,
        seller_id="s-1004",
        title="  PUBLISHED   beta ",
        description="same   desc",
        price_vnd=7_000_000,
    )

    # Target 3 has identical non-active siblings (pending, auto_rejected, needs_human,
    # rejected, expired) — NONE of these should block human approval.
    with clean_db_engine.begin() as conn:
        for overrides in (
            {"status": ListingStatus.PENDING},
            {
                "status": ListingStatus.AUTO_REJECTED,
                "automated_outcome": AutomatedOutcome.REJECTED,
                "automated_reasons": [{"rule_id": "R1", "message": "banned"}],
                "automated_decided_at": now - timedelta(minutes=2),
            },
            {
                "status": ListingStatus.NEEDS_HUMAN,
                "automated_outcome": AutomatedOutcome.ESCALATED,
                "automated_reasons": _ESCALATED_REASONS,
                "automated_decided_at": now - timedelta(minutes=2),
            },
            {
                "status": ListingStatus.REJECTED,
                "automated_outcome": AutomatedOutcome.ESCALATED,
                "automated_reasons": _ESCALATED_REASONS,
                "automated_decided_at": now - timedelta(minutes=3),
                "human_outcome": HumanOutcome.REJECTED,
                "human_reasons": [
                    {"rule_id": "HUMAN", "message": "no", "detail": {"moderator_id": "m"}}
                ],
                "human_decided_at": now - timedelta(minutes=2),
            },
            {
                "status": ListingStatus.EXPIRED,
                "automated_outcome": AutomatedOutcome.APPROVED,
                "automated_reasons": [{"rule_id": "DEFAULT", "message": "ok"}],
                "automated_decided_at": now - timedelta(minutes=4),
                "published_at": now - timedelta(minutes=3),
                "expired_at": now - timedelta(minutes=1),
            },
        ):
            insert_listing(
                conn,
                listing_id=uuid4(),
                seller_id="s-1004",
                category_id="c-phones",
                title="Non-Active Sibling Phone",
                description="Clean",
                price_vnd=8_000_000,
                **overrides,
            )
    target_clear = _seed_needs_human(
        clean_db_engine,
        seller_id="s-1004",
        title="Non-Active Sibling Phone",
        description="Clean",
        price_vnd=8_000_000,
    )

    before_auto = _load(clean_db_engine, target_vs_auto)
    before_pub = _load(clean_db_engine, target_vs_pub)

    with TestClient(app) as client:
        r1 = client.post(
            f"/v1/listings/{target_vs_auto}/decision",
            json={"decision": "approve", "moderator_id": "mod-1"},
        )
        _assert_error(r1, status_code=409, code="duplicate_active_listing")

        r2 = client.post(
            f"/v1/listings/{target_vs_pub}/decision",
            json={"decision": "approve", "moderator_id": "mod-1"},
        )
        _assert_error(r2, status_code=409, code="duplicate_active_listing")

        r3 = client.post(
            f"/v1/listings/{target_clear}/decision",
            json={"decision": "approve", "moderator_id": "mod-1"},
        )
        assert r3.status_code == 200
        assert r3.json()["status"] == "published"

    assert _load(clean_db_engine, target_vs_auto) == before_auto
    assert _load(clean_db_engine, target_vs_pub) == before_pub


# ---------------------------------------------------------------------------
# 4. Human rejection succeeds without a seller lock
# ---------------------------------------------------------------------------


def test_human_rejection_succeeds_without_acquiring_seller_lock(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_needs_human(clean_db_engine, seller_id="s-1004", title="Rejectable Phone")

    holder_engine = create_db_engine(database_url)
    api_engine = create_db_engine(database_url, lock_timeout_ms=200)
    app = create_app(
        health_service=HealthService(_Ready()),
        human_decision_service=HumanModerationService(PostgresHumanModerationUnitOfWork(api_engine)),
    )
    try:
        with holder_engine.connect() as holder_conn, holder_conn.begin():
            holder_conn.execute(
                select(sellers_table.c.id)
                .where(sellers_table.c.id == "s-1004")
                .with_for_update()
            ).one()

            with TestClient(app) as client:
                resp = client.post(
                    f"/v1/listings/{listing_id}/decision",
                    json={
                        "decision": "reject",
                        "moderator_id": "mod-fast",
                        "note": "No seller lock",
                    },
                )

        assert resp.status_code == 200
        assert resp.json()["status"] == "rejected"
        rec = _load(clean_db_engine, listing_id)
        assert rec.status is ListingStatus.REJECTED
        assert rec.published_at is None
    finally:
        holder_engine.dispose()
        api_engine.dispose()


# ---------------------------------------------------------------------------
# 5. Concurrency: same listing (approve vs reject), duplicate listings, mixed worker race
# ---------------------------------------------------------------------------


def test_concurrent_approve_vs_reject_on_same_listing_commits_single_winner(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_needs_human(clean_db_engine, seller_id="s-1004", title="Raced listing")

    eng_a = create_db_engine(database_url)
    eng_b = create_db_engine(database_url)
    start_barrier = threading.Barrier(2)

    class _BarrierUoW(PostgresHumanModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            start_barrier.wait(timeout=5)
            with super().transaction() as tx:
                yield tx

    svc_a = HumanModerationService(_BarrierUoW(eng_a))
    svc_b = HumanModerationService(_BarrierUoW(eng_b))

    def _run(svc: HumanModerationService, outcome: HumanOutcome, mod_id: str):
        try:
            view = svc.resolve(
                ResolveHumanDecisionCommand(
                    listing_id=listing_id,
                    outcome=outcome,
                    moderator_id=mod_id,
                    note=f"note-{mod_id}",
                )
            )
            return ("ok", view)
        except InvalidListingStatusError:
            return ("conflict", None)

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            fut_approve = pool.submit(_run, svc_a, HumanOutcome.APPROVED, "mod-approve")
            fut_reject = pool.submit(_run, svc_b, HumanOutcome.REJECTED, "mod-reject")
            res_approve = fut_approve.result(timeout=10)
            res_reject = fut_reject.result(timeout=10)
    finally:
        eng_a.dispose()
        eng_b.dispose()

    outcomes = [res_approve[0], res_reject[0]]
    assert sorted(outcomes) == ["conflict", "ok"]
    winner_view = res_approve[1] if res_approve[0] == "ok" else res_reject[1]
    assert winner_view is not None

    final = _load(clean_db_engine, listing_id)
    assert final.status is winner_view.status
    assert final.human_outcome is winner_view.human_outcome
    assert final.human_reasons == winner_view.human_reasons
    assert final.human_decided_at == winner_view.human_decided_at
    if winner_view.human_outcome is HumanOutcome.APPROVED:
        assert final.status is ListingStatus.PUBLISHED
        assert final.published_at is not None
    else:
        assert final.status is ListingStatus.REJECTED
        assert final.published_at is None


def test_deterministic_locked_handoff_prevents_second_decision_on_same_listing(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    """Thread 1 locks listing FOR UPDATE, Thread 2 demonstrably blocks on listings row lock,
    Thread 1 commits approval, Thread 2 wakes via EvalPlanQual and receives 409 conflict."""
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_needs_human(clean_db_engine, seller_id="s-1004", title="Handoff listing")

    eng1 = create_db_engine(database_url)
    eng2 = create_db_engine(database_url)
    t1_locked = threading.Event()
    release_t1 = threading.Event()

    class _PausingFirstUoW(PostgresHumanModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_lock = tx.lock_listing_for_human_decision

                def _lock_and_pause(lid: UUID):
                    locked = orig_lock(lid)
                    t1_locked.set()
                    assert release_t1.wait(timeout=5)
                    return locked

                tx.lock_listing_for_human_decision = _lock_and_pause  # type: ignore[method-assign]
                yield tx

    svc1 = HumanModerationService(_PausingFirstUoW(eng1))
    svc2 = HumanModerationService(PostgresHumanModerationUnitOfWork(eng2))

    def _run_second() -> str:
        try:
            svc2.resolve(
                ResolveHumanDecisionCommand(
                    listing_id=listing_id,
                    outcome=HumanOutcome.REJECTED,
                    moderator_id="mod-loser",
                    note="should not overwrite",
                )
            )
            return "ok"
        except InvalidListingStatusError:
            return "conflict"

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(
                svc1.resolve,
                ResolveHumanDecisionCommand(
                    listing_id=listing_id,
                    outcome=HumanOutcome.APPROVED,
                    moderator_id="mod-winner",
                    note="winner note",
                ),
            )
            assert t1_locked.wait(timeout=5)
            f2 = pool.submit(_run_second)
            _wait_until_waiting_lock(clean_db_engine, query_pattern="%FROM listings%FOR UPDATE%")
            release_t1.set()

            winner = f1.result(timeout=10)
            loser_result = f2.result(timeout=10)
    finally:
        eng1.dispose()
        eng2.dispose()

    assert winner.status is ListingStatus.PUBLISHED
    assert loser_result == "conflict"
    rec = _load(clean_db_engine, listing_id)
    assert rec.status is ListingStatus.PUBLISHED
    assert rec.human_outcome is HumanOutcome.APPROVED
    assert rec.human_reasons is not None
    assert rec.human_reasons[0]["detail"] == {"moderator_id": "mod-winner", "note": "winner note"}
    assert rec.published_at is not None


def test_concurrent_human_approvals_of_duplicate_listings_commit_only_one_published(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    """Two duplicate needs_human listings race on the seller lock:
    Thread 1 acquires seller lock first, Thread 2 demonstrably blocks on sellers lock,
    Thread 1 commits published, Thread 2 runs fresh R3 SELECT and receives 409."""
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    id_1 = _seed_needs_human(
        clean_db_engine,
        seller_id="s-1004",
        title="Duplicate Needs Human",
        description="Identical item",
        price_vnd=6_500_000,
    )
    id_2 = _seed_needs_human(
        clean_db_engine,
        seller_id="s-1004",
        title="  duplicate   needs human ",
        description="IDENTICAL\titem",
        price_vnd=6_500_000,
    )

    eng1 = create_db_engine(database_url)
    eng2 = create_db_engine(database_url)
    seller_locked = threading.Event()
    release_first = threading.Event()

    class _PauseAfterSellerLockUoW(PostgresHumanModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_lock_seller = tx.lock_seller_for_approval

                def _lock_seller_and_pause(seller_id: str) -> None:
                    orig_lock_seller(seller_id)
                    seller_locked.set()
                    assert release_first.wait(timeout=5)

                tx.lock_seller_for_approval = _lock_seller_and_pause  # type: ignore[method-assign]
                yield tx

    svc1 = HumanModerationService(_PauseAfterSellerLockUoW(eng1))
    svc2 = HumanModerationService(PostgresHumanModerationUnitOfWork(eng2))

    def _run_second() -> str:
        try:
            svc2.resolve(
                ResolveHumanDecisionCommand(
                    listing_id=id_2,
                    outcome=HumanOutcome.APPROVED,
                    moderator_id="mod-2",
                )
            )
            return "ok"
        except DuplicateActiveListingError:
            return "duplicate_conflict"

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(
                svc1.resolve,
                ResolveHumanDecisionCommand(
                    listing_id=id_1,
                    outcome=HumanOutcome.APPROVED,
                    moderator_id="mod-1",
                ),
            )
            assert seller_locked.wait(timeout=5)
            f2 = pool.submit(_run_second)
            _wait_until_waiting_lock(
                clean_db_engine, query_pattern="%FROM sellers%FOR NO KEY UPDATE%"
            )
            release_first.set()

            winner = f1.result(timeout=10)
            second_outcome = f2.result(timeout=10)
    finally:
        eng1.dispose()
        eng2.dispose()

    assert winner.status is ListingStatus.PUBLISHED
    assert second_outcome == "duplicate_conflict"

    rec1 = _load(clean_db_engine, id_1)
    rec2 = _load(clean_db_engine, id_2)
    assert rec1.status is ListingStatus.PUBLISHED
    assert rec1.published_at is not None
    assert rec2.status is ListingStatus.NEEDS_HUMAN
    assert rec2.human_outcome is None
    assert rec2.human_reasons is None
    assert rec2.human_decided_at is None
    assert rec2.published_at is None


def test_mixed_automated_worker_wins_race_against_human_approval(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    """Worker acquires seller lock first and commits auto_approved; blocked human approval
    wakes up, runs fresh R3 SELECT, sees auto_approved duplicate, and fails with 409."""
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    pending_id = uuid4()
    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=pending_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Mixed Race Phone A",
            description="Same details",
            price_vnd=6_000_000,
        )
    needs_human_id = _seed_needs_human(
        clean_db_engine,
        seller_id="s-1002",
        title="mixed race phone a",
        description="SAME\tdetails",
        price_vnd=6_000_000,
    )

    worker_eng = create_db_engine(database_url)
    human_eng = create_db_engine(database_url)
    worker_has_seller = threading.Event()
    release_worker_commit = threading.Event()
    human_finished = threading.Event()

    class _CoordinatedWorkerUoW(PostgresAutomatedModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_lock = tx.lock_and_load_seller

                def _lock_and_hold(seller_id: str):
                    seller = orig_lock(seller_id)
                    worker_has_seller.set()
                    assert release_worker_commit.wait(timeout=5)
                    return seller

                tx.lock_and_load_seller = _lock_and_hold  # type: ignore[method-assign]
                yield tx

    worker_svc = AutomatedModerationService(_CoordinatedWorkerUoW(worker_eng))
    # Pause immediate publication until human check finishes so human observes auto_approved too.
    orig_pub = worker_svc.publish_auto_approved

    def _delayed_pub(**kwargs: Any):
        assert human_finished.wait(timeout=5)
        return orig_pub(**kwargs)

    worker_svc.publish_auto_approved = _delayed_pub  # type: ignore[method-assign]
    human_svc = HumanModerationService(PostgresHumanModerationUnitOfWork(human_eng))

    def _run_human() -> str:
        try:
            human_svc.resolve(
                ResolveHumanDecisionCommand(
                    listing_id=needs_human_id,
                    outcome=HumanOutcome.APPROVED,
                    moderator_id="mod-1",
                )
            )
            return "ok"
        except DuplicateActiveListingError:
            return "duplicate_conflict"
        finally:
            human_finished.set()

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f_worker = pool.submit(worker_svc.process_next_pending)
            assert worker_has_seller.wait(timeout=5)
            f_human = pool.submit(_run_human)
            _wait_until_waiting_lock(
                clean_db_engine, query_pattern="%FROM sellers%FOR NO KEY UPDATE%"
            )
            release_worker_commit.set()

            human_outcome = f_human.result(timeout=10)
            worker_result = f_worker.result(timeout=10)
    finally:
        worker_eng.dispose()
        human_eng.dispose()

    assert human_outcome == "duplicate_conflict"
    assert worker_result.status is ModerationPassStatus.PROCESSED
    assert worker_result.listing_status is ListingStatus.PUBLISHED

    rec_worker = _load(clean_db_engine, pending_id)
    rec_human = _load(clean_db_engine, needs_human_id)
    assert rec_worker.status is ListingStatus.PUBLISHED
    assert rec_human.status is ListingStatus.NEEDS_HUMAN
    assert rec_human.human_outcome is None
    assert rec_human.published_at is None


def test_mixed_human_approval_wins_race_against_automated_worker(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    """Human approval acquires seller lock first; automated worker hits NOWAIT contention,
    defers, human commits published, and worker's subsequent retry rejects with R3."""
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    pending_id = uuid4()
    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=pending_id,
            seller_id="s-1002",
            category_id="c-phones",
            title="Mixed Race Phone B",
            description="Same details",
            price_vnd=6_000_000,
        )
    needs_human_id = _seed_needs_human(
        clean_db_engine,
        seller_id="s-1002",
        title="  MIXED   race phone b ",
        description="same\ndetails",
        price_vnd=6_000_000,
    )

    human_eng = create_db_engine(database_url)
    worker_eng = create_db_engine(database_url)
    human_has_seller = threading.Event()
    release_human_commit = threading.Event()

    class _CoordinatedHumanUoW(PostgresHumanModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_lock = tx.lock_seller_for_approval

                def _lock_and_hold(seller_id: str) -> None:
                    orig_lock(seller_id)
                    human_has_seller.set()
                    assert release_human_commit.wait(timeout=5)

                tx.lock_seller_for_approval = _lock_and_hold  # type: ignore[method-assign]
                yield tx

    human_svc = HumanModerationService(_CoordinatedHumanUoW(human_eng))
    worker_svc = AutomatedModerationService(
        PostgresAutomatedModerationUnitOfWork(worker_eng),
        contention_defer_ms=lambda: 150,
    )

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f_human = pool.submit(
                human_svc.resolve,
                ResolveHumanDecisionCommand(
                    listing_id=needs_human_id,
                    outcome=HumanOutcome.APPROVED,
                    moderator_id="mod-win",
                ),
            )
            assert human_has_seller.wait(timeout=5)

            # While human holds seller lock, worker hits NOWAIT contention and defers safely.
            first_worker_pass = worker_svc.process_next_pending()
            assert first_worker_pass.status is ModerationPassStatus.DEFERRED_CONTENTION
            assert first_worker_pass.listing_id == pending_id

            release_human_commit.set()
            human_view = f_human.result(timeout=10)
            assert human_view.status is ListingStatus.PUBLISHED

        # Make deferred pending row immediately due and run worker again -> must reject R3.
        with clean_db_engine.begin() as conn:
            conn.execute(
                update(listings_table)
                .where(listings_table.c.id == pending_id)
                .values(next_attempt_at=None)
            )
        retry_pass = worker_svc.process_next_pending()
        assert retry_pass.status is ModerationPassStatus.PROCESSED
        assert retry_pass.listing_status is ListingStatus.AUTO_REJECTED
    finally:
        human_eng.dispose()
        worker_eng.dispose()

    rec_human = _load(clean_db_engine, needs_human_id)
    rec_worker = _load(clean_db_engine, pending_id)
    assert rec_human.status is ListingStatus.PUBLISHED
    assert rec_worker.status is ListingStatus.AUTO_REJECTED
    assert rec_worker.automated_reasons is not None
    assert rec_worker.automated_reasons[0]["rule_id"] == "R3"
    assert rec_worker.automated_reasons[0]["detail"]["duplicate_listing_id"] == str(needs_human_id)
    assert rec_worker.automated_reasons[0]["detail"]["duplicate_status"] == "published"


# ---------------------------------------------------------------------------
# 6. Seller lock timeout -> 503, rollback, ambiguous commit, repeated decisions
# ---------------------------------------------------------------------------


def test_seller_lock_timeout_returns_503_and_leaves_listing_unchanged(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_needs_human(clean_db_engine, seller_id="s-1004", title="Timeout Phone")
    before = _load(clean_db_engine, listing_id)

    holder_engine = create_db_engine(database_url)
    short_lock_engine = create_db_engine(database_url, lock_timeout_ms=150)
    app = create_app(
        health_service=HealthService(_Ready()),
        human_decision_service=HumanModerationService(
            PostgresHumanModerationUnitOfWork(short_lock_engine)
        ),
    )
    try:
        with holder_engine.connect() as holder_conn, holder_conn.begin():
            holder_conn.execute(
                select(sellers_table.c.id)
                .where(sellers_table.c.id == "s-1004")
                .with_for_update(key_share=True)
            ).one()

            with TestClient(app) as client:
                resp = client.post(
                    f"/v1/listings/{listing_id}/decision",
                    json={"decision": "approve", "moderator_id": "mod-timeout"},
                )

        _assert_error(resp, status_code=503, code="service_unavailable")
        assert _load(clean_db_engine, listing_id) == before
    finally:
        holder_engine.dispose()
        short_lock_engine.dispose()


def test_rollback_failed_duplicate_check_ambiguous_commit_and_repeated_decisions(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = _bootstrap(database_url, seed_dir, alembic_ini_path)
    listing_id = _seed_needs_human(clean_db_engine, seller_id="s-1004", title="Safety Phone")
    before = _load(clean_db_engine, listing_id)

    # (a) Confirmed pre-commit rollback leaves listing unchanged.
    class _RollbackAfterUpdateUoW(PostgresHumanModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                orig_persist = tx.persist_human_decision

                def _persist_then_fail(**kwargs: Any):
                    res = orig_persist(**kwargs)
                    assert res is not None
                    raise OperationalError("COMMIT", {}, Exception("simulated pre-commit drop"))

                tx.persist_human_decision = _persist_then_fail  # type: ignore[method-assign]
                yield tx

    rollback_app = create_app(
        health_service=HealthService(_Ready()),
        human_decision_service=HumanModerationService(_RollbackAfterUpdateUoW(clean_db_engine)),
    )
    with TestClient(rollback_app) as client:
        r_rb = client.post(
            f"/v1/listings/{listing_id}/decision",
            json={"decision": "approve", "moderator_id": "mod-rb"},
        )
    _assert_error(r_rb, status_code=503, code="service_unavailable")
    assert _load(clean_db_engine, listing_id) == before

    # (b) Unavailable duplicate check NEVER approves the listing.
    class _UnavailableDupUoW(PostgresHumanModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            with super().transaction() as tx:
                tx.find_active_duplicates = (  # type: ignore[method-assign]
                    lambda **_kwargs: DuplicateCheckResult.unavailable()
                )
                yield tx

    dup_fail_app = create_app(
        health_service=HealthService(_Ready()),
        human_decision_service=HumanModerationService(_UnavailableDupUoW(clean_db_engine)),
    )
    with TestClient(dup_fail_app) as client:
        r_dup_fail = client.post(
            f"/v1/listings/{listing_id}/decision",
            json={"decision": "approve", "moderator_id": "mod-dup-fail"},
        )
    _assert_error(r_dup_fail, status_code=500, code="internal_error")
    assert _load(clean_db_engine, listing_id) == before

    # (c) Ambiguous commit: PG commits, ack drops -> 503 (never 200); GET reveals committed
    # result; repeated decisions receive 409 and never overwrite the committed winner.
    class _AmbiguousCommitUoW(PostgresHumanModerationUnitOfWork):
        @contextmanager
        def transaction(self):
            try:
                with self._engine.connect() as conn, conn.begin():
                    yield PostgresHumanModerationTransaction(conn)
                raise OperationalError("COMMIT", {}, Exception("connection lost after commit"))
            except OperationalError:
                raise DatabaseUnavailableError() from None

    ambiguous_app = create_app(
        health_service=HealthService(_Ready()),
        human_decision_service=HumanModerationService(_AmbiguousCommitUoW(clean_db_engine)),
    )
    with TestClient(ambiguous_app) as client:
        r_ambig = client.post(
            f"/v1/listings/{listing_id}/decision",
            json={"decision": "approve", "moderator_id": "mod-committed", "note": "first commit"},
        )
    _assert_error(r_ambig, status_code=503, code="service_unavailable")

    committed = _load(clean_db_engine, listing_id)
    assert committed.status is ListingStatus.PUBLISHED
    assert committed.human_outcome is HumanOutcome.APPROVED
    assert committed.published_at is not None

    normal_app = create_app(settings=settings)
    with TestClient(normal_app) as client:
        r_get = client.get(f"/v1/listings/{listing_id}")
        assert r_get.status_code == 200
        assert r_get.json()["status"] == "published"
        assert r_get.json()["decision"]["reasons"][0]["detail"] == {
            "moderator_id": "mod-committed",
            "note": "first commit",
        }

        for repeated_action in ("approve", "reject"):
            r_repeat = client.post(
                f"/v1/listings/{listing_id}/decision",
                json={
                    "decision": repeated_action,
                    "moderator_id": "mod-second",
                    "note": "attempt overwrite",
                },
            )
            _assert_error(r_repeat, status_code=409, code="invalid_listing_status")

    assert _load(clean_db_engine, listing_id) == committed


# ---------------------------------------------------------------------------
# 7. Idempotency replay after human resolution & sanitized logging hygiene
# ---------------------------------------------------------------------------


def test_submission_idempotency_replay_returns_human_resolved_status_and_sanitizes_logs(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    settings = _bootstrap(database_url, seed_dir, alembic_ini_path)
    app = create_app(settings=settings)
    worker_svc = AutomatedModerationService(
        PostgresAutomatedModerationUnitOfWork(clean_db_engine)
    )

    payload_approve = json.dumps(
        {
            "seller_id": "s-1004",
            "category_id": "c-phones",
            "title": "Keyed Approve Phone",
            "description": "Original listing",
            "price_vnd": 6_000_000,
        }
    ).encode("utf-8")
    payload_reject = json.dumps(
        {
            "seller_id": "s-1004",
            "category_id": "c-phones",
            "title": "Keyed Reject Phone",
            "description": "Original listing 2",
            "price_vnd": 6_100_000,
        }
    ).encode("utf-8")

    secret_note = "SECRET_MODERATOR_NOTE_DO_NOT_LOG_42"
    caplog.set_level("DEBUG")

    with TestClient(app) as client:
        s1 = client.post(
            "/v1/listings",
            content=payload_approve,
            headers={"Idempotency-Key": "idem-human-approve"},
        )
        assert s1.status_code == 202
        id_1 = s1.json()["id"]

        s2 = client.post(
            "/v1/listings",
            content=payload_reject,
            headers={"Idempotency-Key": "idem-human-reject"},
        )
        assert s2.status_code == 202
        id_2 = s2.json()["id"]

        # Worker escalates both unverified-seller listings to needs_human.
        assert worker_svc.process_next_pending().listing_status is ListingStatus.NEEDS_HUMAN
        assert worker_svc.process_next_pending().listing_status is ListingStatus.NEEDS_HUMAN

        # Approve listing 1 and reject listing 2.
        a1 = client.post(
            f"/v1/listings/{id_1}/decision",
            json={"decision": "approve", "moderator_id": "mod-1", "note": secret_note},
        )
        assert a1.status_code == 200
        assert a1.json()["status"] == "published"

        a2 = client.post(
            f"/v1/listings/{id_2}/decision",
            json={"decision": "reject", "moderator_id": "mod-2", "note": secret_note},
        )
        assert a2.status_code == 200
        assert a2.json()["status"] == "rejected"

        # Keyed submission replays now return 200 with the human-resolved statuses.
        replay_1 = client.post(
            "/v1/listings",
            content=payload_approve,
            headers={"Idempotency-Key": "idem-human-approve"},
        )
        assert replay_1.status_code == 200
        assert replay_1.json() == {"id": id_1, "status": "published"}

        replay_2 = client.post(
            "/v1/listings",
            content=payload_reject,
            headers={"Idempotency-Key": "idem-human-reject"},
        )
        assert replay_2.status_code == 200
        assert replay_2.json() == {"id": id_2, "status": "rejected"}

        # Trigger 409 and 500 paths with the secret note to confirm zero log/error leakage.
        r409 = client.post(
            f"/v1/listings/{id_1}/decision",
            json={"decision": "reject", "moderator_id": "mod-3", "note": secret_note},
        )
        _assert_error(r409, status_code=409, code="invalid_listing_status")

    with clean_db_engine.begin() as conn:
        conn.execute(text("DROP TABLE listings"))
    with TestClient(app) as client:
        r500 = client.post(
            f"/v1/listings/{id_1}/decision",
            json={"decision": "approve", "moderator_id": "mod-4", "note": secret_note},
        )
    _assert_error(r500, status_code=500, code="internal_error")

    combined_logs = "\n".join(record.getMessage() for record in caplog.records)
    for forbidden in (secret_note, "DETAIL:", "CONTEXT:"):
        assert forbidden not in combined_logs
        assert forbidden not in r409.text
        assert forbidden not in r500.text
