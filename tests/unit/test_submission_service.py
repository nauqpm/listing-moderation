import asyncio
import json
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import DataError, DBAPIError, InterfaceError, OperationalError, ProgrammingError

from listing_moderation.adapters.inbound.http.app import create_app
from listing_moderation.adapters.outbound.postgres.listings import (
    is_jsonb_representability_error,
    is_transient_database_error,
)
from listing_moderation.application.health import HealthService
from listing_moderation.application.ports import (
    AcceptedListing,
    IdempotencyLookupResult,
)
from listing_moderation.application.submissions import (
    DatabaseInternalError,
    DatabaseUnavailableError,
    IdempotencyConflictError,
    JsonbRepresentabilityError,
    ListingSubmissionService,
    SubmissionOutcome,
    SubmitListingCommand,
    UnknownCategoryError,
    UnknownSellerError,
)
from listing_moderation.domain.listings import ListingStatus

pytestmark = pytest.mark.unit


class _StubReadinessChecker:
    def is_ready(self) -> bool:
        return True


class _FakePgError(Exception):
    def __init__(self, sqlstate: str | None) -> None:
        super().__init__("pg error")
        self.sqlstate = sqlstate


@dataclass
class _FakeTransaction:
    events: list[str]
    jsonb_error: Exception | None = None
    idempotency_results: list[IdempotencyLookupResult | None] | None = None
    seller_ok: bool = True
    category_ok: bool = True
    insert_returns_conflict: bool = False
    recorded_insert_kwargs: dict[str, object] | None = None
    _lookup_index: int = 0

    def validate_jsonb_representability(self, raw_json: str) -> None:
        self.events.append("validate_jsonb")
        if self.jsonb_error is not None:
            raise self.jsonb_error

    def find_idempotency_match(
        self,
        *,
        idempotency_key: str,
        raw_json: str,
    ) -> IdempotencyLookupResult | None:
        self.events.append("find_idempotency")
        if not self.idempotency_results:
            return None
        idx = min(self._lookup_index, len(self.idempotency_results) - 1)
        self._lookup_index += 1
        return self.idempotency_results[idx]

    def seller_exists(self, seller_id: str) -> bool:
        self.events.append("seller_exists")
        return self.seller_ok

    def category_exists(self, category_id: str) -> bool:
        self.events.append("category_exists")
        return self.category_ok

    def try_insert_pending_listing(
        self,
        *,
        listing_id: UUID,
        seller_id: str,
        category_id: str,
        title: str,
        description: str,
        price_vnd: int,
        idempotency_key: str | None,
        raw_json: str | None,
    ) -> AcceptedListing | None:
        self.events.append("try_insert")
        self.recorded_insert_kwargs = {
            "listing_id": listing_id,
            "seller_id": seller_id,
            "category_id": category_id,
            "title": title,
            "description": description,
            "price_vnd": price_vnd,
            "idempotency_key": idempotency_key,
            "raw_json": raw_json,
        }
        if self.insert_returns_conflict:
            return None
        return AcceptedListing(id=listing_id, status=ListingStatus.PENDING)


class _FakeUnitOfWork:
    def __init__(
        self,
        tx: _FakeTransaction,
        *,
        commit_error: Exception | None = None,
    ) -> None:
        self._tx = tx
        self._commit_error = commit_error
        self.committed = False
        self.rolled_back = False

    @contextmanager
    def transaction(self):
        try:
            yield self._tx
            if self._commit_error is not None:
                raise self._commit_error
            self.committed = True
        except Exception:
            self.rolled_back = True
            raise


def _sample_command(**overrides: object) -> SubmitListingCommand:
    data: dict[str, object] = {
        "seller_id": "s-1001",
        "category_id": "c-phones",
        "title": "iPhone 15",
        "description": "Good",
        "price_vnd": 6_000_000,
        "raw_json": (
            '{"seller_id":"s-1001","category_id":"c-phones","title":"iPhone 15",'
            '"description":"Good","price_vnd":6000000}'
        ),
        "idempotency_key": None,
    }
    data.update(overrides)
    return SubmitListingCommand(**data)  # type: ignore[arg-type]


def test_submission_service_unkeyed_precedence_and_null_payload() -> None:
    events: list[str] = []
    tx = _FakeTransaction(events=events)
    uow = _FakeUnitOfWork(tx)
    fixed_id = uuid4()
    service = ListingSubmissionService(uow, id_generator=lambda: fixed_id)

    result = service.submit(_sample_command(idempotency_key=None))

    assert result.listing_id == fixed_id
    assert result.status is ListingStatus.PENDING
    assert result.outcome is SubmissionOutcome.CREATED
    assert uow.committed is True
    assert events == ["validate_jsonb", "seller_exists", "category_exists", "try_insert"]
    assert tx.recorded_insert_kwargs is not None
    assert tx.recorded_insert_kwargs["idempotency_key"] is None
    assert tx.recorded_insert_kwargs["raw_json"] is None


def test_submission_service_resolves_existing_key_before_reference_checks() -> None:
    existing_id = uuid4()
    events: list[str] = []
    tx = _FakeTransaction(
        events=events,
        idempotency_results=[
            IdempotencyLookupResult(
                listing_id=existing_id,
                status=ListingStatus.PUBLISHED,
                payload_matches=True,
            )
        ],
        seller_ok=False,
        category_ok=False,
    )
    uow = _FakeUnitOfWork(tx)
    service = ListingSubmissionService(uow)

    result = service.submit(_sample_command(idempotency_key="key-1"))

    assert result.listing_id == existing_id
    assert result.status is ListingStatus.PUBLISHED
    assert result.outcome is SubmissionOutcome.REPLAYED
    assert events == ["validate_jsonb", "find_idempotency"]


def test_submission_service_resolves_conflict_loser_with_second_select() -> None:
    winner_id = uuid4()
    events: list[str] = []
    tx = _FakeTransaction(
        events=events,
        idempotency_results=[
            None,
            IdempotencyLookupResult(
                listing_id=winner_id,
                status=ListingStatus.PENDING,
                payload_matches=True,
            ),
        ],
        insert_returns_conflict=True,
    )
    uow = _FakeUnitOfWork(tx)
    service = ListingSubmissionService(uow)

    result = service.submit(_sample_command(idempotency_key="race-key"))

    assert result.listing_id == winner_id
    assert result.outcome is SubmissionOutcome.REPLAYED
    assert events == [
        "validate_jsonb",
        "find_idempotency",
        "seller_exists",
        "category_exists",
        "try_insert",
        "find_idempotency",
    ]


def test_submission_service_conflict_loser_different_payload_raises_409_and_rolls_back() -> None:
    events: list[str] = []
    tx = _FakeTransaction(
        events=events,
        idempotency_results=[
            None,
            IdempotencyLookupResult(
                listing_id=uuid4(),
                status=ListingStatus.PENDING,
                payload_matches=False,
            ),
        ],
        insert_returns_conflict=True,
    )
    uow = _FakeUnitOfWork(tx)
    service = ListingSubmissionService(uow)

    with pytest.raises(IdempotencyConflictError):
        service.submit(_sample_command(idempotency_key="race-key"))

    assert uow.rolled_back is True
    assert uow.committed is False


def test_submission_service_commit_failure_does_not_return_created() -> None:
    tx = _FakeTransaction(events=[])
    uow = _FakeUnitOfWork(tx, commit_error=DatabaseUnavailableError())
    service = ListingSubmissionService(uow)

    with pytest.raises(DatabaseUnavailableError):
        service.submit(_sample_command(idempotency_key="key-commit-fail"))

    assert uow.committed is False
    assert uow.rolled_back is True


def test_postgres_error_classification_distinguishes_jsonb_400_transient_503_and_internal_500() -> (
    None
):
    for code in ("22P02", "22003", "22021", "22023", "22032"):
        jsonb_err = DataError("SELECT", {}, _FakePgError(code))
        assert is_jsonb_representability_error(jsonb_err) is True
        assert is_transient_database_error(jsonb_err) is False

    # Non-JSONB-cast data errors (arithmetic or SQL/JSON path query codes) must not map to 400.
    for code in ("22012", "22033", "2203A"):
        non_jsonb_data_err = DataError("SELECT", {}, _FakePgError(code))
        assert is_jsonb_representability_error(non_jsonb_data_err) is False
        assert is_transient_database_error(non_jsonb_data_err) is False

    for code in ("08006", "08007", "25P03", "40001", "40003", "40P01", "53300", "55P03", "57014"):
        db_err = DBAPIError("SELECT", {}, _FakePgError(code))
        assert is_jsonb_representability_error(db_err) is False
        assert is_transient_database_error(db_err) is True

    # Deferred integrity violation (40002) and schema errors (42P01) must not map to 503 or 400.
    for code in ("40002", "42P01", "23514"):
        non_transient = DBAPIError("SELECT", {}, _FakePgError(code))
        assert is_jsonb_representability_error(non_transient) is False
        assert is_transient_database_error(non_transient) is False

    op_err = OperationalError("SELECT", {}, _FakePgError("08006"))
    assert is_transient_database_error(op_err) is True

    iface_err = InterfaceError("SELECT", {}, _FakePgError(None))
    assert is_transient_database_error(iface_err) is True

    prog_err = ProgrammingError("SELECT", {}, _FakePgError("42P01"))
    assert is_jsonb_representability_error(prog_err) is False
    assert is_transient_database_error(prog_err) is False


@pytest.mark.parametrize(
    ("exc", "expected_status", "expected_code"),
    [
        (JsonbRepresentabilityError(), 400, "invalid_request"),
        (IdempotencyConflictError(), 409, "idempotency_conflict"),
        (UnknownSellerError(), 422, "unknown_seller"),
        (UnknownCategoryError(), 422, "unknown_category"),
        (DatabaseUnavailableError(), 503, "service_unavailable"),
        (DatabaseInternalError(), 500, "internal_error"),
        (RuntimeError("secret sql parameter leak"), 500, "internal_error"),
    ],
)
def test_http_post_listings_maps_application_errors_without_leakage(
    exc: Exception,
    expected_status: int,
    expected_code: str,
) -> None:
    class _FailingService:
        def submit(self, _command: SubmitListingCommand):
            raise exc

    app = create_app(
        health_service=HealthService(_StubReadinessChecker()),
        submission_service=_FailingService(),  # type: ignore[arg-type]
    )
    body = json.dumps(
        {
            "seller_id": "s-1001",
            "category_id": "c-phones",
            "title": "Phone",
            "description": "",
            "price_vnd": 1000,
        }
    ).encode("utf-8")

    with TestClient(app, raise_server_exceptions=False) as client:
        resp = client.post(
            "/v1/listings",
            content=body,
            headers={"Idempotency-Key": "SECRET-KEY-999"},
        )

    assert resp.status_code == expected_status
    payload = resp.json()
    assert set(payload.keys()) == {"error"}
    assert payload["error"]["code"] == expected_code
    assert "SECRET-KEY-999" not in resp.text
    assert "secret sql parameter leak" not in resp.text


def test_http_post_listings_runs_sync_submission_off_event_loop() -> None:
    observed_threads: dict[str, int] = {}

    class _ThreadRecordingService:
        def submit(self, _command: SubmitListingCommand):
            observed_threads["worker"] = threading.get_ident()
            return type(
                "Result",
                (),
                {
                    "listing_id": uuid4(),
                    "status": ListingStatus.PENDING,
                    "outcome": SubmissionOutcome.CREATED,
                },
            )()

    app = create_app(
        health_service=HealthService(_StubReadinessChecker()),
        submission_service=_ThreadRecordingService(),  # type: ignore[arg-type]
    )

    body = json.dumps(
        {
            "seller_id": "s-1001",
            "category_id": "c-phones",
            "title": "Phone",
            "description": "",
            "price_vnd": 1000,
        }
    ).encode("utf-8")

    async def _invoke_asgi() -> int:
        observed_threads["event_loop"] = threading.get_ident()
        response_status = 0

        async def receive() -> dict[str, object]:
            return {"type": "http.request", "body": body, "more_body": False}

        async def send(message: dict[str, object]) -> None:
            nonlocal response_status
            if message["type"] == "http.response.start":
                response_status = int(message["status"])  # type: ignore[arg-type]

        scope = {
            "type": "http",
            "asgi": {"version": "3.0"},
            "http_version": "1.1",
            "method": "POST",
            "scheme": "http",
            "path": "/v1/listings",
            "raw_path": b"/v1/listings",
            "query_string": b"",
            "headers": [(b"content-type", b"application/json")],
            "client": ("127.0.0.1", 12345),
            "server": ("testserver", 80),
        }
        await app(scope, receive, send)
        return response_status

    status_code = asyncio.run(_invoke_asgi())
    assert status_code == 202
    assert observed_threads["worker"] != observed_threads["event_loop"]
