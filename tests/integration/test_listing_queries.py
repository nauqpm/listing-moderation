import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, event, update
from sqlalchemy.exc import ProgrammingError

from listing_moderation.adapters.inbound.cli.bootstrap import run_bootstrap
from listing_moderation.adapters.inbound.http.app import create_app
from listing_moderation.adapters.outbound.postgres.engine import create_db_engine
from listing_moderation.adapters.outbound.postgres.listings import (
    PostgresListingQueryStore,
    get_listing_by_id,
    insert_listing,
)
from listing_moderation.adapters.outbound.postgres.schema import listings_table
from listing_moderation.application.health import HealthService
from listing_moderation.application.queries import ListingQueryService
from listing_moderation.config import Settings
from listing_moderation.domain.listings import (
    AutomatedOutcome,
    HumanOutcome,
    ListingStatus,
)

pytestmark = pytest.mark.integration

_T0 = datetime(2026, 3, 1, 10, 0, 0, tzinfo=UTC)
_T1 = datetime(2026, 3, 1, 10, 1, 0, tzinfo=UTC)
_T2 = datetime(2026, 3, 1, 10, 2, 0, tzinfo=UTC)
_T3 = datetime(2026, 3, 1, 10, 3, 0, tzinfo=UTC)
_T4 = datetime(2026, 3, 1, 10, 4, 0, tzinfo=UTC)

_PUBLIC_LISTING_KEYS = {
    "id",
    "seller_id",
    "title",
    "description",
    "price_vnd",
    "category_id",
    "status",
    "created_at",
    "decided_at",
    "decision",
}

_FORBIDDEN_INTERNAL_FIELDS = {
    "idempotency_key",
    "submission_payload",
    "normalized_title",
    "normalized_description",
    "automated_outcome",
    "automated_reasons",
    "automated_decided_at",
    "human_outcome",
    "human_reasons",
    "human_decided_at",
    "published_at",
    "expired_at",
    "failure_count",
    "next_attempt_at",
    "last_error_code",
    "last_failed_at",
    "processing_blocked_at",
    "retry_generation",
}

_AUTO_APPROVED_REASONS = [
    {"rule_id": "DEFAULT", "message": "All automated checks passed"},
]
_AUTO_REJECTED_REASONS = [
    {
        "rule_id": "R1",
        "message": 'title contains banned term "replica"',
        "detail": {"matched_terms": ["replica"], "fields": ["title"]},
    },
]
_AUTO_ESCALATED_REASONS = [
    {"rule_id": "R5", "message": "Seller is not verified"},
]
_HUMAN_APPROVED_REASONS = [
    {
        "rule_id": "HUMAN",
        "message": "Approved after manual verification",
        "detail": {"moderator_id": "mod-42", "note": "invoice checked"},
    },
]
_HUMAN_APPROVED_NO_NOTE_REASONS = [
    {
        "rule_id": "HUMAN",
        "message": "Approved by moderator",
        "detail": {"moderator_id": "mod-99"},
    },
]
_HUMAN_REJECTED_REASONS = [
    {
        "rule_id": "HUMAN",
        "message": "Rejected after manual review",
        "detail": {"moderator_id": "mod-42", "note": "suspicious photos"},
    },
]


def _settings_for(
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> Settings:
    return Settings(
        database_url=database_url,
        seed_dir=seed_dir,
        alembic_ini_path=alembic_ini_path,
        db_connect_timeout_seconds=3,
        readiness_statement_timeout_ms=2000,
    )


def _bootstrapped_app(
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
):
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    run_bootstrap(settings)
    return create_app(settings=settings)


def _iso_utc(dt: datetime) -> str:
    return dt.isoformat().replace("+00:00", "Z")


def _assert_error(resp, *, status_code: int, code: str) -> None:
    assert resp.status_code == status_code
    body = resp.json()
    assert set(body.keys()) == {"error"}
    assert set(body["error"].keys()) == {"code", "message"}
    assert body["error"]["code"] == code


def _assert_public_listing_shape(payload: dict[str, Any]) -> None:
    assert set(payload.keys()) == _PUBLIC_LISTING_KEYS
    for forbidden in _FORBIDDEN_INTERNAL_FIELDS:
        assert forbidden not in payload


def _listing_json_bytes(**overrides: object) -> bytes:
    payload: dict[str, object] = {
        "seller_id": "s-1001",
        "category_id": "c-phones",
        "title": "  Đie\u0302\u0323n   Thoa\u0323i iPhone 15  ",
        "description": "Máy\tđẹp\n99%",
        "price_vnd": 6_000_000,
    }
    payload.update(overrides)
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


# ---------------------------------------------------------------------------
# 1. Detail endpoint (GET /v1/listings/{id}) & all 9 lifecycle snapshots
# ---------------------------------------------------------------------------


def test_detail_returns_200_for_pending_and_404_for_unknown_or_malformed_uuid(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    listing_id = uuid4()
    original_title = "  Đie\u0302\u0323n   Thoa\u0323i  iPhone 15 Pro  "
    original_desc = "Nguyên\thộp\nchưa kích hoạt"

    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=listing_id,
            seller_id="s-1001",
            category_id="c-phones",
            title=original_title,
            description=original_desc,
            price_vnd=15_500_000,
            idempotency_key="secret-idem-key-detail",
            submission_payload={"secret_ext": "do-not-expose"},
            created_at=_T0,
            failure_count=2,
            last_error_code="transient_err",
            retry_generation=4,
        )

    with TestClient(app) as client:
        resp = client.get(f"/v1/listings/{listing_id}")
        assert resp.status_code == 200
        data = resp.json()
        _assert_public_listing_shape(data)
        assert data == {
            "id": str(listing_id),
            "seller_id": "s-1001",
            "title": original_title,
            "description": original_desc,
            "price_vnd": 15_500_000,
            "category_id": "c-phones",
            "status": "pending",
            "created_at": _iso_utc(_T0),
            "decided_at": None,
            "decision": None,
        }
        assert "secret-idem-key-detail" not in resp.text
        assert "do-not-expose" not in resp.text

        # Unknown valid UUID -> 404 listing_not_found
        unknown_id = uuid4()
        r_unknown = client.get(f"/v1/listings/{unknown_id}")
        _assert_error(r_unknown, status_code=404, code="listing_not_found")
        assert str(unknown_id) not in r_unknown.text

        # Malformed UUIDs -> 404 listing_not_found without leaking raw segment
        for bad_id in (
            "not-a-uuid",
            "550e8400e29b41d4a716446655440000",
            "SECRET-BAD-PATH-VALUE",
        ):
            r_bad = client.get(f"/v1/listings/{bad_id}")
            _assert_error(r_bad, status_code=404, code="listing_not_found")
            assert bad_id not in r_bad.text


@pytest.mark.parametrize(
    (
        "case_name",
        "insert_overrides",
        "expected_status",
        "expected_decided_at",
        "expected_decision",
    ),
    [
        (
            "1_pending",
            {"status": ListingStatus.PENDING},
            "pending",
            None,
            None,
        ),
        (
            "2_auto_approved",
            {
                "status": ListingStatus.AUTO_APPROVED,
                "automated_outcome": AutomatedOutcome.APPROVED,
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
            },
            "auto_approved",
            _iso_utc(_T1),
            {"outcome": "approved", "reasons": _AUTO_APPROVED_REASONS},
        ),
        (
            "3_auto_rejected",
            {
                "status": ListingStatus.AUTO_REJECTED,
                "automated_outcome": AutomatedOutcome.REJECTED,
                "automated_reasons": _AUTO_REJECTED_REASONS,
                "automated_decided_at": _T1,
            },
            "auto_rejected",
            _iso_utc(_T1),
            {"outcome": "rejected", "reasons": _AUTO_REJECTED_REASONS},
        ),
        (
            "4_needs_human",
            {
                "status": ListingStatus.NEEDS_HUMAN,
                "automated_outcome": AutomatedOutcome.ESCALATED,
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
            },
            "needs_human",
            _iso_utc(_T1),
            {"outcome": "escalated", "reasons": _AUTO_ESCALATED_REASONS},
        ),
        (
            "5_published_from_automated",
            {
                "status": ListingStatus.PUBLISHED,
                "automated_outcome": AutomatedOutcome.APPROVED,
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
                "published_at": _T3,
            },
            "published",
            # Publication timestamp (_T3) must NOT overwrite automated_decided_at (_T1).
            _iso_utc(_T1),
            {"outcome": "approved", "reasons": _AUTO_APPROVED_REASONS},
        ),
        (
            "6_published_from_human",
            {
                "status": ListingStatus.PUBLISHED,
                "automated_outcome": AutomatedOutcome.ESCALATED,
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "human_outcome": HumanOutcome.APPROVED,
                "human_reasons": _HUMAN_APPROVED_REASONS,
                "human_decided_at": _T2,
                "published_at": _T2,
            },
            "published",
            _iso_utc(_T2),
            {"outcome": "approved", "reasons": _HUMAN_APPROVED_REASONS},
        ),
        (
            "7_rejected_by_human",
            {
                "status": ListingStatus.REJECTED,
                "automated_outcome": AutomatedOutcome.ESCALATED,
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "human_outcome": HumanOutcome.REJECTED,
                "human_reasons": _HUMAN_REJECTED_REASONS,
                "human_decided_at": _T2,
            },
            "rejected",
            _iso_utc(_T2),
            {"outcome": "rejected", "reasons": _HUMAN_REJECTED_REASONS},
        ),
        (
            "8_expired_from_automated",
            {
                "status": ListingStatus.EXPIRED,
                "automated_outcome": AutomatedOutcome.APPROVED,
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
                "published_at": _T3,
                "expired_at": _T4,
            },
            "expired",
            # Expiry timestamp (_T4) must NOT overwrite automated_decided_at (_T1).
            _iso_utc(_T1),
            {"outcome": "approved", "reasons": _AUTO_APPROVED_REASONS},
        ),
        (
            "9_expired_from_human",
            {
                "status": ListingStatus.EXPIRED,
                "automated_outcome": AutomatedOutcome.ESCALATED,
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "human_outcome": HumanOutcome.APPROVED,
                "human_reasons": _HUMAN_APPROVED_REASONS,
                "human_decided_at": _T2,
                "published_at": _T3,
                "expired_at": _T4,
            },
            "expired",
            # Expiry timestamp (_T4) must NOT overwrite human_decided_at (_T2).
            _iso_utc(_T2),
            {"outcome": "approved", "reasons": _HUMAN_APPROVED_REASONS},
        ),
    ],
)
def test_all_nine_valid_lifecycle_snapshots_project_correctly_over_http(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
    case_name: str,
    insert_overrides: dict[str, Any],
    expected_status: str,
    expected_decided_at: str | None,
    expected_decision: dict[str, Any] | None,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    listing_id = uuid4()

    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=listing_id,
            seller_id="s-1001",
            category_id="c-phones",
            title=f"Lifecycle {case_name}",
            description="Snapshot verification",
            price_vnd=6_000_000,
            created_at=_T0,
            idempotency_key=f"idem-{case_name}",
            submission_payload={"internal": case_name},
            **insert_overrides,
        )

    with TestClient(app) as client:
        detail_resp = client.get(f"/v1/listings/{listing_id}")
        list_resp = client.get("/v1/listings")

    assert detail_resp.status_code == 200, case_name
    assert list_resp.status_code == 200, case_name

    detail_data = detail_resp.json()
    list_data = list_resp.json()
    assert list(list_data.keys()) == ["items"]
    assert len(list_data["items"]) == 1
    assert list_data["items"][0] == detail_data

    _assert_public_listing_shape(detail_data)
    assert detail_data["id"] == str(listing_id)
    assert detail_data["status"] == expected_status
    assert detail_data["created_at"] == _iso_utc(_T0)
    assert detail_data["decided_at"] == expected_decided_at
    assert detail_data["decision"] == expected_decision

    # Verify nested ReasonResponse omits absent detail rather than serializing null.
    if expected_decision is not None:
        for actual_reason, expected_reason in zip(
            detail_data["decision"]["reasons"],
            expected_decision["reasons"],
            strict=True,
        ):
            if "detail" not in expected_reason:
                assert "detail" not in actual_reason


def test_human_reason_detail_with_and_without_note_and_nested_reason_omission(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    id_with_note = uuid4()
    id_without_note = uuid4()
    id_no_detail = uuid4()

    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=id_with_note,
            seller_id="s-1001",
            category_id="c-phones",
            title="With Note",
            description="",
            price_vnd=5_000_000,
            status=ListingStatus.PUBLISHED,
            created_at=_T0,
            automated_outcome=AutomatedOutcome.ESCALATED,
            automated_reasons=_AUTO_ESCALATED_REASONS,
            automated_decided_at=_T1,
            human_outcome=HumanOutcome.APPROVED,
            human_reasons=_HUMAN_APPROVED_REASONS,
            human_decided_at=_T2,
            published_at=_T2,
        )
        insert_listing(
            conn,
            listing_id=id_without_note,
            seller_id="s-1001",
            category_id="c-phones",
            title="Moderator ID Only",
            description="",
            price_vnd=5_000_000,
            status=ListingStatus.PUBLISHED,
            created_at=_T0 + timedelta(seconds=1),
            automated_outcome=AutomatedOutcome.ESCALATED,
            automated_reasons=_AUTO_ESCALATED_REASONS,
            automated_decided_at=_T1,
            human_outcome=HumanOutcome.APPROVED,
            human_reasons=_HUMAN_APPROVED_NO_NOTE_REASONS,
            human_decided_at=_T2,
            published_at=_T2,
        )
        insert_listing(
            conn,
            listing_id=id_no_detail,
            seller_id="s-1001",
            category_id="c-phones",
            title="No Detail",
            description="",
            price_vnd=5_000_000,
            status=ListingStatus.NEEDS_HUMAN,
            created_at=_T0 + timedelta(seconds=2),
            automated_outcome=AutomatedOutcome.ESCALATED,
            automated_reasons=[{"rule_id": "R5", "message": "Unverified seller"}],
            automated_decided_at=_T1,
        )

    with TestClient(app) as client:
        r1 = client.get(f"/v1/listings/{id_with_note}").json()
        r2 = client.get(f"/v1/listings/{id_without_note}").json()
        r3 = client.get(f"/v1/listings/{id_no_detail}").json()

    assert r1["status"] == "published"
    assert r1["decision"]["reasons"][0]["detail"] == {
        "moderator_id": "mod-42",
        "note": "invoice checked",
    }
    assert r2["status"] == "published"
    assert r2["decision"]["reasons"][0]["detail"] == {"moderator_id": "mod-99"}
    assert "note" not in r2["decision"]["reasons"][0]["detail"]
    assert r3["decision"]["reasons"] == [{"rule_id": "R5", "message": "Unverified seller"}]
    assert "detail" not in r3["decision"]["reasons"][0]


# ---------------------------------------------------------------------------
# 2. Collection endpoint (GET /v1/listings): ordering, filtering, limits
# ---------------------------------------------------------------------------


def test_collection_empty_database_returns_empty_items_list(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    with TestClient(app) as client:
        resp = client.get("/v1/listings")

    assert resp.status_code == 200
    assert resp.json() == {"items": []}


def test_collection_ordering_tie_breaker_and_filters(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)

    id_oldest = UUID("00000000-0000-4000-8000-000000000009")
    id_tie_low = UUID("00000000-0000-4000-8000-000000000001")
    id_tie_mid = UUID("00000000-0000-4000-8000-00000000000a")
    id_tie_high = UUID("ffffffff-ffff-4fff-8fff-ffffffffffff")
    id_newest = UUID("00000000-0000-4000-8000-000000000002")

    with clean_db_engine.begin() as conn:
        # Oldest: s-1001, pending
        insert_listing(
            conn,
            listing_id=id_oldest,
            seller_id="s-1001",
            category_id="c-phones",
            title="Oldest",
            description="",
            price_vnd=1_000_000,
            status=ListingStatus.PENDING,
            created_at=_T0,
        )
        # Three rows with identical created_at (_T1) -> must tie-break by id DESC
        insert_listing(
            conn,
            listing_id=id_tie_low,
            seller_id="s-1001",
            category_id="c-phones",
            title="Tie Low",
            description="",
            price_vnd=2_000_000,
            status=ListingStatus.NEEDS_HUMAN,
            created_at=_T1,
            automated_outcome=AutomatedOutcome.ESCALATED,
            automated_reasons=_AUTO_ESCALATED_REASONS,
            automated_decided_at=_T2,
        )
        insert_listing(
            conn,
            listing_id=id_tie_high,
            seller_id="s-1002",
            category_id="c-phones",
            title="Tie High",
            description="",
            price_vnd=3_000_000,
            status=ListingStatus.NEEDS_HUMAN,
            created_at=_T1,
            automated_outcome=AutomatedOutcome.ESCALATED,
            automated_reasons=_AUTO_ESCALATED_REASONS,
            automated_decided_at=_T2,
        )
        insert_listing(
            conn,
            listing_id=id_tie_mid,
            seller_id="s-1001",
            category_id="c-phones",
            title="Tie Mid",
            description="",
            price_vnd=4_000_000,
            status=ListingStatus.PUBLISHED,
            created_at=_T1,
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=_AUTO_APPROVED_REASONS,
            automated_decided_at=_T2,
            published_at=_T3,
        )
        # Newest: s-1002, pending
        insert_listing(
            conn,
            listing_id=id_newest,
            seller_id="s-1002",
            category_id="c-phones",
            title="Newest",
            description="",
            price_vnd=5_000_000,
            status=ListingStatus.PENDING,
            created_at=_T2,
        )

    with TestClient(app) as client:
        # Unfiltered: newest first, equal timestamps ordered by id DESC
        all_resp = client.get("/v1/listings")
        assert all_resp.status_code == 200
        assert [item["id"] for item in all_resp.json()["items"]] == [
            str(id_newest),
            str(id_tie_high),
            str(id_tie_mid),
            str(id_tie_low),
            str(id_oldest),
        ]

        # Seller-only filter (exact match)
        seller_resp = client.get("/v1/listings?seller_id=s-1001")
        assert seller_resp.status_code == 200
        assert [item["id"] for item in seller_resp.json()["items"]] == [
            str(id_tie_mid),
            str(id_tie_low),
            str(id_oldest),
        ]

        # Case-sensitive exact seller match -> different case returns empty
        wrong_case = client.get("/v1/listings?seller_id=S-1001")
        assert wrong_case.status_code == 200
        assert wrong_case.json() == {"items": []}

        # Status-only filter
        status_resp = client.get("/v1/listings?status=needs_human")
        assert status_resp.status_code == 200
        assert [item["id"] for item in status_resp.json()["items"]] == [
            str(id_tie_high),
            str(id_tie_low),
        ]

        # Combined seller + status filter (AND semantics)
        combined_resp = client.get("/v1/listings?seller_id=s-1001&status=needs_human")
        assert combined_resp.status_code == 200
        assert [item["id"] for item in combined_resp.json()["items"]] == [str(id_tie_low)]

        # Combined filter with no matches -> empty array (200)
        no_match = client.get("/v1/listings?seller_id=s-1002&status=published")
        assert no_match.status_code == 200
        assert no_match.json() == {"items": []}

        # Unknown seller & empty seller -> empty array (200, never 404 or 422)
        for query_str in ("?seller_id=s-does-not-exist", "?seller_id="):
            empty_resp = client.get(f"/v1/listings{query_str}")
            assert empty_resp.status_code == 200
            assert empty_resp.json() == {"items": []}

        # Unknown query params are ignored per M2.1 policy
        with_unknown = client.get(
            "/v1/listings?seller_id=s-1001&status=needs_human&offset=99&sort=asc&sort=desc"
        )
        assert with_unknown.status_code == 200
        assert [item["id"] for item in with_unknown.json()["items"]] == [str(id_tie_low)]


def test_collection_default_limit_20_and_explicit_limits_1_and_100_and_invalid_queries(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    inserted_ids_oldest_to_newest: list[str] = []

    with clean_db_engine.begin() as conn:
        for i in range(105):
            lid = uuid4()
            insert_listing(
                conn,
                listing_id=lid,
                seller_id="s-1001",
                category_id="c-phones",
                title=f"Listing {i:03d}",
                description="",
                price_vnd=1_000_000 + i,
                created_at=_T0 + timedelta(seconds=i),
            )
            inserted_ids_oldest_to_newest.append(str(lid))

    expected_newest_first = list(reversed(inserted_ids_oldest_to_newest))

    with TestClient(app) as client:
        # Default limit is 20
        default_resp = client.get("/v1/listings")
        assert default_resp.status_code == 200
        default_ids = [item["id"] for item in default_resp.json()["items"]]
        assert len(default_ids) == 20
        assert default_ids == expected_newest_first[:20]

        # Explicit limit=1
        limit_1 = client.get("/v1/listings?limit=1")
        assert limit_1.status_code == 200
        assert [item["id"] for item in limit_1.json()["items"]] == expected_newest_first[:1]

        # Explicit limit=100
        limit_100 = client.get("/v1/listings?limit=100")
        assert limit_100.status_code == 200
        limit_100_ids = [item["id"] for item in limit_100.json()["items"]]
        assert len(limit_100_ids) == 100
        assert limit_100_ids == expected_newest_first[:100]

        # Invalid limits, statuses, and duplicate recognized parameters -> 400 invalid_query
        for bad_query in (
            "?limit=0",
            "?limit=-1",
            "?limit=101",
            "?limit=01",
            "?limit=+5",
            "?limit=abc",
            "?limit=",
            "?status=draft",
            "?status=PENDING",
            "?status=",
            "?limit=5&limit=10",
            "?seller_id=s-1001&seller_id=s-1002",
            "?status=pending&status=published",
        ):
            bad_resp = client.get(f"/v1/listings{bad_query}")
            _assert_error(bad_resp, status_code=400, code="invalid_query")


# ---------------------------------------------------------------------------
# 3. Read correctness, POST->GET round-trip, non-mutation, isolation, SQL hygiene
# ---------------------------------------------------------------------------


def test_post_then_get_round_trip_and_reads_do_not_mutate_persisted_row(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    title = "  Replica  iPhone 15  "
    desc = "Original\tdesc\nline2"
    body = _listing_json_bytes(
        seller_id="s-1001",
        category_id="c-phones",
        title=title,
        description=desc,
        price_vnd=9_999_999,
        extra_field={"client": "web"},
    )

    with TestClient(app) as client:
        post_resp = client.post(
            "/v1/listings",
            content=body,
            headers={"Content-Type": "application/json", "Idempotency-Key": "post-get-roundtrip"},
        )
        assert post_resp.status_code == 202
        listing_id = UUID(post_resp.json()["id"])

        with clean_db_engine.connect() as conn:
            before = get_listing_by_id(conn, listing_id)
        assert before is not None

        detail_resp = client.get(f"/v1/listings/{listing_id}")
        list_resp = client.get("/v1/listings?seller_id=s-1001&status=pending")

    assert detail_resp.status_code == 200
    assert list_resp.status_code == 200
    detail = detail_resp.json()
    _assert_public_listing_shape(detail)
    assert detail["id"] == str(listing_id)
    assert detail["seller_id"] == "s-1001"
    assert detail["category_id"] == "c-phones"
    assert detail["title"] == title
    assert detail["description"] == desc
    assert detail["price_vnd"] == 9_999_999
    assert detail["status"] == "pending"
    assert detail["decided_at"] is None
    assert detail["decision"] is None
    assert list_resp.json() == {"items": [detail]}

    with clean_db_engine.connect() as conn:
        after = get_listing_by_id(conn, listing_id)
    assert after == before


def test_uncommitted_changes_are_not_visible_and_committed_changes_become_visible(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    existing_id = uuid4()
    uncommitted_new_id = uuid4()

    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=existing_id,
            seller_id="s-1001",
            category_id="c-phones",
            title="Initial Pending",
            description="Before update",
            price_vnd=5_000_000,
            status=ListingStatus.PENDING,
            created_at=_T0,
        )

    writer_engine = create_db_engine(database_url, connect_timeout_seconds=3)
    try:
        with TestClient(app) as client, writer_engine.connect() as writer_conn:
            trans = writer_conn.begin()
            try:
                # 1. Insert a new listing and update the existing listing without committing.
                insert_listing(
                    writer_conn,
                    listing_id=uncommitted_new_id,
                    seller_id="s-1001",
                    category_id="c-phones",
                    title="Uncommitted New",
                    description="Should not leak",
                    price_vnd=7_000_000,
                    status=ListingStatus.PENDING,
                    created_at=_T1,
                )
                writer_conn.execute(
                    update(listings_table)
                    .where(listings_table.c.id == existing_id)
                    .values(
                        status=ListingStatus.NEEDS_HUMAN.value,
                        automated_outcome=AutomatedOutcome.ESCALATED.value,
                        automated_reasons=_AUTO_ESCALATED_REASONS,
                        automated_decided_at=_T1,
                    )
                )

                # While writer_conn is uncommitted, reads must NOT observe either write.
                r_uncommitted = client.get(f"/v1/listings/{uncommitted_new_id}")
                _assert_error(r_uncommitted, status_code=404, code="listing_not_found")

                r_existing_before = client.get(f"/v1/listings/{existing_id}")
                assert r_existing_before.status_code == 200
                assert r_existing_before.json()["status"] == "pending"
                assert r_existing_before.json()["decision"] is None

                r_list_before = client.get("/v1/listings")
                assert r_list_before.status_code == 200
                assert [item["id"] for item in r_list_before.json()["items"]] == [
                    str(existing_id)
                ]

                # 2. Commit the writer transaction.
                trans.commit()
            except Exception:
                trans.rollback()
                raise

            # 3. Subsequent reads immediately observe both committed changes.
            r_committed_new = client.get(f"/v1/listings/{uncommitted_new_id}")
            assert r_committed_new.status_code == 200
            assert r_committed_new.json()["title"] == "Uncommitted New"

            r_existing_after = client.get(f"/v1/listings/{existing_id}")
            assert r_existing_after.status_code == 200
            assert r_existing_after.json()["status"] == "needs_human"
            assert r_existing_after.json()["decision"] == {
                "outcome": "escalated",
                "reasons": _AUTO_ESCALATED_REASONS,
            }

            r_list_after = client.get("/v1/listings")
            assert r_list_after.status_code == 200
            assert [item["id"] for item in r_list_after.json()["items"]] == [
                str(uncommitted_new_id),
                str(existing_id),
            ]
    finally:
        writer_engine.dispose()


def test_large_keyed_submission_payload_is_not_selected_or_decoded_during_reads(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    run_bootstrap(settings)

    # First submit a ~700 KiB keyed listing via the real POST endpoint.
    post_app = create_app(settings=settings)
    large_blob = "X" * (700 * 1024)
    large_body = _listing_json_bytes(
        title="Large Keyed Payload",
        description="Small public description",
        huge_extension_blob=large_blob,
    )
    assert len(large_body) > 700_000

    with TestClient(post_app) as post_client:
        created = post_client.post(
            "/v1/listings",
            content=large_body,
            headers={"Content-Type": "application/json", "Idempotency-Key": "large-payload-key"},
        )
        assert created.status_code == 202
        listing_id = created.json()["id"]

    # Wire a dedicated engine with a SQL listener and single-connection pool to verify
    # exact executed SQL, zero submission_payload selection, no locks, and pool release.
    read_engine = create_db_engine(
        database_url,
        connect_timeout_seconds=3,
        pool_size=1,
        max_overflow=0,
    )
    executed_sql: list[str] = []

    def _capture_sql(_conn, _cursor, statement, _parameters, _context, _executemany) -> None:
        executed_sql.append(statement)

    event.listen(read_engine, "before_cursor_execute", _capture_sql)

    class _Ready:
        def is_ready(self) -> bool:
            return True

    read_app = create_app(
        health_service=HealthService(_Ready()),
        query_service=ListingQueryService(PostgresListingQueryStore(read_engine)),
    )
    try:
        with TestClient(read_app) as client:
            r_detail = client.get(f"/v1/listings/{listing_id}")
            assert r_detail.status_code == 200
            assert r_detail.json()["title"] == "Large Keyed Payload"
            assert "huge_extension_blob" not in r_detail.text

            r_list = client.get("/v1/listings?seller_id=s-1001")
            assert r_list.status_code == 200
            assert len(r_list.json()["items"]) == 1
            assert "huge_extension_blob" not in r_list.text

        # Exactly 2 queries executed (one per GET request) — no N+1, no extra queries.
        listing_queries = [stmt for stmt in executed_sql if "FROM listings" in stmt]
        assert len(listing_queries) == 2
        for stmt in listing_queries:
            upper = stmt.upper()
            assert "SUBMISSION_PAYLOAD" not in upper
            assert "IDEMPOTENCY_KEY" not in upper
            assert "NORMALIZED_TITLE" not in upper
            assert "NORMALIZED_DESCRIPTION" not in upper
            assert "PUBLISHED_AT" not in upper
            assert "EXPIRED_AT" not in upper
            assert "FAILURE_COUNT" not in upper
            assert "RETRY_GENERATION" not in upper
            assert "FOR UPDATE" not in upper
            assert "FOR SHARE" not in upper
            assert "SKIP LOCKED" not in upper
            assert "JOIN" not in upper

        assert read_engine.pool.checkedout() == 0
    finally:
        event.remove(read_engine, "before_cursor_execute", _capture_sql)
        read_engine.dispose()


def test_database_outage_503_and_unexpected_db_error_500_and_connection_release(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    listing_id = uuid4()

    # 1. Unreachable DB -> 503 service_unavailable for both GET endpoints.
    unreachable_app = create_app(
        settings=Settings(
            database_url="postgresql+psycopg://moderation:moderation@127.0.0.1:1/moderation",
            seed_dir=seed_dir,
            alembic_ini_path=alembic_ini_path,
            db_connect_timeout_seconds=1,
            readiness_statement_timeout_ms=500,
        )
    )
    with TestClient(unreachable_app) as client:
        r_detail_503 = client.get(f"/v1/listings/{listing_id}")
        r_list_503 = client.get("/v1/listings?seller_id=SECRET_SELLER")
    _assert_error(r_detail_503, status_code=503, code="service_unavailable")
    _assert_error(r_list_503, status_code=503, code="service_unavailable")
    assert "SECRET_SELLER" not in r_list_503.text
    assert "127.0.0.1" not in r_detail_503.text

    # 2. Unmigrated empty DB -> ProgrammingError -> 500 internal_error and pool release.
    pool_engine = create_db_engine(
        database_url,
        connect_timeout_seconds=3,
        pool_size=1,
        max_overflow=0,
    )

    class _Ready:
        def is_ready(self) -> bool:
            return True

    unmigrated_app = create_app(
        health_service=HealthService(_Ready()),
        query_service=ListingQueryService(PostgresListingQueryStore(pool_engine)),
    )
    try:
        with TestClient(unmigrated_app, raise_server_exceptions=False) as client:
            r_detail_500 = client.get(f"/v1/listings/{listing_id}")
            r_list_500 = client.get("/v1/listings?seller_id=SECRET_SELLER")
            # Third call proves the single-connection pool was cleanly released after failures.
            r_repeat_500 = client.get("/v1/listings")

        for resp in (r_detail_500, r_list_500, r_repeat_500):
            _assert_error(resp, status_code=500, code="internal_error")
            assert "listings" not in resp.text
            assert "SECRET_SELLER" not in resp.text
            assert ProgrammingError.__name__ not in resp.text
        assert pool_engine.pool.checkedout() == 0
    finally:
        pool_engine.dispose()


def test_human_decision_endpoint_returns_listing_not_found_for_unknown_id(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    with TestClient(app) as client:
        resp = client.post(
            f"/v1/listings/{uuid4()}/decision",
            content=b'{"decision":"approve","moderator_id":"m-1"}',
            headers={"Content-Type": "application/json"},
        )
    _assert_error(resp, status_code=404, code="listing_not_found")
