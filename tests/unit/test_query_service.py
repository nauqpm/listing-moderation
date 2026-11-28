import asyncio
import json
import threading
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.dialects import postgresql

from listing_moderation.adapters.inbound.http.app import create_app
from listing_moderation.adapters.inbound.http.schemas import ListingResponse
from listing_moderation.adapters.outbound.postgres.listings import (
    build_listing_collection_query,
    build_listing_detail_query,
)
from listing_moderation.application.errors import (
    DatabaseInternalError,
    DatabaseUnavailableError,
)
from listing_moderation.application.health import HealthService
from listing_moderation.application.queries import (
    ListingQueryService,
    ListListingsQuery,
)
from listing_moderation.domain.listings import (
    AutomatedOutcome,
    HumanOutcome,
    ListingStatus,
    ListingView,
    derive_current_decision,
)

pytestmark = pytest.mark.unit

_T0 = datetime(2026, 2, 1, 10, 0, 0, tzinfo=UTC)
_T1 = datetime(2026, 2, 1, 10, 1, 0, tzinfo=UTC)
_T2 = datetime(2026, 2, 1, 10, 2, 0, tzinfo=UTC)

_INTERNAL_COLUMNS = (
    "idempotency_key",
    "submission_payload",
    "normalized_title",
    "normalized_description",
    "published_at",
    "expired_at",
    "failure_count",
    "next_attempt_at",
    "last_error_code",
    "last_failed_at",
    "processing_blocked_at",
    "retry_generation",
)


class _StubReadinessChecker:
    def is_ready(self) -> bool:
        return True


def _sample_view(**overrides: Any) -> ListingView:
    data: dict[str, Any] = {
        "id": uuid4(),
        "seller_id": "s-1001",
        "category_id": "c-phones",
        "title": "  iPhone 15 Pro  ",
        "description": "Original\tbox\n99%",
        "price_vnd": 6_000_000,
        "status": ListingStatus.PENDING,
        "created_at": _T0,
        "automated_outcome": None,
        "automated_reasons": None,
        "automated_decided_at": None,
        "human_outcome": None,
        "human_reasons": None,
        "human_decided_at": None,
    }
    data.update(overrides)
    return ListingView(**data)


class _InMemoryQueryStore:
    def __init__(
        self,
        items: list[ListingView] | None = None,
        *,
        error: Exception | None = None,
    ) -> None:
        self._items = list(items or [])
        self._error = error
        self.detail_calls: list[UUID] = []
        self.list_calls: list[dict[str, Any]] = []

    def get_by_id(self, listing_id: UUID) -> ListingView | None:
        self.detail_calls.append(listing_id)
        if self._error is not None:
            raise self._error
        for item in self._items:
            if item.id == listing_id:
                return item
        return None

    def list_listings(
        self,
        *,
        seller_id: str | None = None,
        status: ListingStatus | None = None,
        limit: int = 20,
    ) -> list[ListingView]:
        self.list_calls.append({"seller_id": seller_id, "status": status, "limit": limit})
        if self._error is not None:
            raise self._error
        return self._items[:limit]


# ---------------------------------------------------------------------------
# 1. Domain single-phase decision derivation & ListingView projection
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("name", "kwargs"),
    [
        (
            "human_outcome_only",
            {
                "automated_outcome": AutomatedOutcome.ESCALATED,
                "automated_reasons": [{"rule_id": "R5", "message": "Unverified"}],
                "automated_decided_at": _T1,
                "human_outcome": HumanOutcome.APPROVED,
                "human_reasons": None,
                "human_decided_at": None,
            },
        ),
        (
            "human_reasons_without_outcome",
            {
                "automated_outcome": AutomatedOutcome.ESCALATED,
                "automated_reasons": [{"rule_id": "R5", "message": "Unverified"}],
                "automated_decided_at": _T1,
                "human_outcome": None,
                "human_reasons": [{"rule_id": "HUMAN", "message": "Approved"}],
                "human_decided_at": _T2,
            },
        ),
        (
            "human_missing_decided_at",
            {
                "automated_outcome": AutomatedOutcome.ESCALATED,
                "automated_reasons": [{"rule_id": "R5", "message": "Unverified"}],
                "automated_decided_at": _T1,
                "human_outcome": HumanOutcome.REJECTED,
                "human_reasons": [{"rule_id": "HUMAN", "message": "Rejected"}],
                "human_decided_at": None,
            },
        ),
        (
            "automated_missing_reasons",
            {
                "automated_outcome": AutomatedOutcome.APPROVED,
                "automated_reasons": None,
                "automated_decided_at": _T1,
                "human_outcome": None,
                "human_reasons": None,
                "human_decided_at": None,
            },
        ),
        (
            "automated_missing_decided_at",
            {
                "automated_outcome": AutomatedOutcome.REJECTED,
                "automated_reasons": [{"rule_id": "R1", "message": "Banned"}],
                "automated_decided_at": None,
                "human_outcome": None,
                "human_reasons": None,
                "human_decided_at": None,
            },
        ),
    ],
)
def test_derive_current_decision_rejects_incomplete_phases_never_mixing_phases(
    name: str,
    kwargs: dict[str, Any],
) -> None:
    with pytest.raises(ValueError, match="Incomplete"):
        derive_current_decision(**kwargs)


def test_listing_view_and_response_project_single_phase_and_omit_absent_detail() -> None:
    human_view = _sample_view(
        status=ListingStatus.PUBLISHED,
        automated_outcome=AutomatedOutcome.ESCALATED,
        automated_reasons=[{"rule_id": "R5", "message": "Unverified seller"}],
        automated_decided_at=_T1,
        human_outcome=HumanOutcome.APPROVED,
        human_reasons=[
            {
                "rule_id": "HUMAN",
                "message": "Approved by moderator",
                "detail": {"moderator_id": "mod-7"},
            },
            {
                "rule_id": "HUMAN",
                "message": "Secondary note omitted",
            },
        ],
        human_decided_at=_T2,
    )

    assert human_view.current_outcome is HumanOutcome.APPROVED
    assert human_view.current_decided_at == _T2
    assert human_view.current_reasons == human_view.human_reasons

    dumped = ListingResponse.from_record(human_view).model_dump(mode="json")
    assert dumped["status"] == "published"
    assert dumped["decided_at"] == _T2.isoformat().replace("+00:00", "Z")
    assert dumped["decision"] == {
        "outcome": "approved",
        "reasons": [
            {
                "rule_id": "HUMAN",
                "message": "Approved by moderator",
                "detail": {"moderator_id": "mod-7"},
            },
            {
                "rule_id": "HUMAN",
                "message": "Secondary note omitted",
            },
        ],
    }
    assert "detail" not in dumped["decision"]["reasons"][1]


# ---------------------------------------------------------------------------
# 2. SQL query builders (minimal projection, no locks, no joins, parameterized)
# ---------------------------------------------------------------------------


def test_detail_and_collection_sql_select_minimal_public_columns_without_locks_or_joins() -> None:
    listing_id = uuid4()
    detail_sql = str(
        build_listing_detail_query(listing_id).compile(dialect=postgresql.dialect())
    )
    collection_sql = str(
        build_listing_collection_query(
            seller_id="s-1001",
            status=ListingStatus.PUBLISHED,
            limit=20,
        ).compile(dialect=postgresql.dialect())
    )

    for sql in (detail_sql, collection_sql):
        upper = sql.upper()
        assert "FOR UPDATE" not in upper
        assert "FOR NO KEY UPDATE" not in upper
        assert "FOR SHARE" not in upper
        assert "SKIP LOCKED" not in upper
        assert "JOIN" not in upper
        for forbidden_col in _INTERNAL_COLUMNS:
            assert forbidden_col not in sql

    assert "s-1001" not in collection_sql
    assert "published" not in collection_sql
    assert "WHERE listings.seller_id = %(seller_id_1)s AND listings.status = %(status_1)s" in (
        collection_sql
    )
    assert "ORDER BY listings.created_at DESC, listings.id DESC" in collection_sql
    assert "LIMIT %(param_1)s" in collection_sql


def test_collection_sql_preserves_empty_string_seller_filter() -> None:
    sql = str(
        build_listing_collection_query(seller_id="", status=None, limit=5).compile(
            dialect=postgresql.dialect()
        )
    )
    assert "WHERE listings.seller_id = %(seller_id_1)s" in sql


# ---------------------------------------------------------------------------
# 3. ListingQueryService & HTTP route behavior (validation, errors, threadpool)
# ---------------------------------------------------------------------------


def test_query_service_delegates_and_guards_limit_bounds() -> None:
    store = _InMemoryQueryStore([_sample_view()])
    service = ListingQueryService(store)

    items = service.list_listings(
        ListListingsQuery(seller_id="s-1001", status=ListingStatus.PENDING, limit=1)
    )
    assert len(items) == 1
    assert store.list_calls == [
        {"seller_id": "s-1001", "status": ListingStatus.PENDING, "limit": 1}
    ]

    for bad_limit in (0, -1, 101):
        with pytest.raises(ValueError, match="between 1 and 100"):
            service.list_listings(ListListingsQuery(limit=bad_limit))


@pytest.mark.parametrize(
    ("exc", "expected_status", "expected_code"),
    [
        (DatabaseUnavailableError(), 503, "service_unavailable"),
        (DatabaseInternalError(), 500, "internal_error"),
        (RuntimeError("secret_db_password SELECT * FROM listings"), 500, "internal_error"),
    ],
)
def test_http_get_endpoints_map_database_errors_without_leakage(
    exc: Exception,
    expected_status: int,
    expected_code: str,
) -> None:
    store = _InMemoryQueryStore(error=exc)
    app = create_app(
        health_service=HealthService(_StubReadinessChecker()),
        query_service=ListingQueryService(store),
    )
    listing_id = uuid4()

    with TestClient(app, raise_server_exceptions=False) as client:
        r_detail = client.get(f"/v1/listings/{listing_id}")
        r_list = client.get("/v1/listings?seller_id=SECRET_SELLER_999&limit=10")

    for resp in (r_detail, r_list):
        assert resp.status_code == expected_status
        body = resp.json()
        assert set(body.keys()) == {"error"}
        assert body["error"]["code"] == expected_code
        assert "secret_db_password" not in resp.text
        assert "SECRET_SELLER_999" not in resp.text
        assert str(listing_id) not in resp.text
        assert "SELECT" not in resp.text


def test_http_validation_short_circuits_before_query_store() -> None:
    store = _InMemoryQueryStore()
    app = create_app(
        health_service=HealthService(_StubReadinessChecker()),
        query_service=ListingQueryService(store),
    )

    with TestClient(app) as client:
        r_bad_uuid = client.get("/v1/listings/SECRET-MALFORMED-ID")
        r_bad_limit = client.get("/v1/listings?limit=101")
        r_bad_status = client.get("/v1/listings?status=SECRET_STATUS")
        r_dup = client.get("/v1/listings?seller_id=s-1&seller_id=s-2")

    assert r_bad_uuid.status_code == 404
    assert r_bad_uuid.json()["error"]["code"] == "listing_not_found"
    assert "SECRET-MALFORMED-ID" not in r_bad_uuid.text

    for resp in (r_bad_limit, r_bad_status, r_dup):
        assert resp.status_code == 400
        assert resp.json()["error"]["code"] == "invalid_query"
    assert "SECRET_STATUS" not in r_bad_status.text
    assert store.detail_calls == []
    assert store.list_calls == []


def test_http_get_endpoints_run_sync_queries_off_event_loop() -> None:
    observed_threads: dict[str, int] = {}
    view = _sample_view()

    class _ThreadRecordingStore:
        def get_by_id(self, listing_id: UUID) -> ListingView | None:
            observed_threads["detail_worker"] = threading.get_ident()
            return view if listing_id == view.id else None

        def list_listings(
            self,
            *,
            seller_id: str | None = None,
            status: ListingStatus | None = None,
            limit: int = 20,
        ) -> list[ListingView]:
            observed_threads["list_worker"] = threading.get_ident()
            return [view]

    app = create_app(
        health_service=HealthService(_StubReadinessChecker()),
        query_service=ListingQueryService(_ThreadRecordingStore()),
    )

    async def _invoke(path: str) -> tuple[int, dict[str, Any]]:
        observed_threads["event_loop"] = threading.get_ident()
        response_status = 0
        response_body = bytearray()

        async def receive() -> dict[str, object]:
            return {"type": "http.request", "body": b"", "more_body": False}

        async def send(message: dict[str, object]) -> None:
            nonlocal response_status
            if message["type"] == "http.response.start":
                response_status = int(message["status"])  # type: ignore[arg-type]
            elif message["type"] == "http.response.body":
                response_body.extend(message.get("body", b""))  # type: ignore[arg-type]

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "GET",
            "scheme": "http",
            "path": path,
            "raw_path": path.encode("ascii"),
            "query_string": b"",
            "headers": [],
            "client": ("127.0.0.1", 12345),
            "server": ("testserver", 80),
        }
        await app(scope, receive, send)
        return response_status, json.loads(response_body.decode("utf-8"))

    async def _run_both() -> None:
        s1, b1 = await _invoke(f"/v1/listings/{view.id}")
        s2, b2 = await _invoke("/v1/listings")
        assert s1 == 200 and b1["id"] == str(view.id)
        assert s2 == 200 and len(b2["items"]) == 1

    asyncio.run(_run_both())
    assert observed_threads["detail_worker"] != observed_threads["event_loop"]
    assert observed_threads["list_worker"] != observed_threads["event_loop"]
