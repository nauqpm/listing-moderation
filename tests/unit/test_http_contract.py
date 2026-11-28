import asyncio
import json
from typing import Annotated
from uuid import UUID

import pytest
from fastapi import APIRouter, Depends, FastAPI
from fastapi.testclient import TestClient

from listing_moderation.adapters.inbound.http.app import create_app
from listing_moderation.adapters.inbound.http.json_parser import MAX_BODY_BYTES, JsonNumber
from listing_moderation.adapters.inbound.http.request_parsing import (
    parse_human_decision_request,
    parse_idempotency_key,
    parse_listing_id_path,
    parse_listing_query,
    parse_listing_request,
)
from listing_moderation.adapters.inbound.http.validation import (
    ValidatedHumanDecisionRequest,
    ValidatedListingQuery,
    ValidatedListingRequest,
)
from listing_moderation.application.health import HealthService

pytestmark = pytest.mark.unit


class _StubReadinessChecker:
    def __init__(self, ready: bool = True) -> None:
        self._ready = ready

    def is_ready(self) -> bool:
        return self._ready


def _build_test_app(*, ready: bool = True) -> FastAPI:
    """Create the real app and attach test-only routes to exercise M2.1 dependencies."""
    app = create_app(health_service=HealthService(_StubReadinessChecker(ready=ready)))
    test_router = APIRouter(prefix="/_test")

    @test_router.post("/listings")
    async def _test_submit_listing(
        listing: Annotated[ValidatedListingRequest, Depends(parse_listing_request)],
        idempotency_key: Annotated[str | None, Depends(parse_idempotency_key)],
    ) -> dict[str, object]:
        extra_big = listing.payload.get("extra_big")
        return {
            "seller_id": listing.seller_id,
            "category_id": listing.category_id,
            "title": listing.title,
            "description": listing.description,
            "price_vnd": listing.price_vnd,
            "raw_json": listing.raw_json,
            "extra_big_raw": extra_big.raw if isinstance(extra_big, JsonNumber) else None,
            "idempotency_key": idempotency_key,
        }

    @test_router.get("/listings")
    async def _test_list_listings(
        query: Annotated[ValidatedListingQuery, Depends(parse_listing_query)],
    ) -> dict[str, object]:
        return {
            "seller_id": query.seller_id,
            "status": query.status.value if query.status is not None else None,
            "limit": query.limit,
        }

    @test_router.get("/listings/{id}")
    async def _test_get_listing(
        listing_id: Annotated[UUID, Depends(parse_listing_id_path)],
    ) -> dict[str, str]:
        return {"id": str(listing_id)}

    @test_router.post("/listings/{id}/decision")
    async def _test_human_decision(
        listing_id: Annotated[UUID, Depends(parse_listing_id_path)],
        decision: Annotated[ValidatedHumanDecisionRequest, Depends(parse_human_decision_request)],
    ) -> dict[str, object]:
        return {
            "id": str(listing_id),
            "decision": decision.decision.value,
            "moderator_id": decision.moderator_id,
            "note": decision.note,
            "has_note": decision.has_note,
        }

    @test_router.get("/boom")
    async def _test_boom() -> dict[str, str]:
        raise RuntimeError(
            "postgresql://secret_user:secret_pass@db:5432/moderation SELECT * FROM listings"
        )

    @test_router.get("/typed-query")
    async def _test_fastapi_validation(count: int) -> dict[str, int]:
        return {"count": count}

    app.include_router(test_router)
    return app


def _assert_error_envelope(response, *, status_code: int, code: str) -> str:
    assert response.status_code == status_code
    body = response.json()
    assert set(body.keys()) == {"error"}
    assert set(body["error"].keys()) == {"code", "message"}
    assert body["error"]["code"] == code
    assert isinstance(body["error"]["message"], str)
    assert len(body["error"]["message"]) > 0
    return body["error"]["message"]


def _valid_listing_bytes(**overrides: object) -> bytes:
    payload: dict[str, object] = {
        "seller_id": "s-1001",
        "category_id": "c-phones",
        "title": "iPhone 15",
        "description": "Clean phone",
        "price_vnd": 6000000,
    }
    payload.update(overrides)
    return json.dumps(payload).encode("utf-8")


# ---------------------------------------------------------------------------
# Body-size streaming & 413 enforcement
# ---------------------------------------------------------------------------


def test_http_accepts_exact_1mib_and_rejects_1mib_plus_one_with_413() -> None:
    app = _build_test_app()
    prefix = (
        b'{"seller_id":"s-1","category_id":"c-1","title":"t","description":"",'
        b'"price_vnd":0,"pad":"'
    )
    suffix = b'"}'

    exact_body = prefix + (b"x" * (MAX_BODY_BYTES - len(prefix) - len(suffix))) + suffix
    assert len(exact_body) == MAX_BODY_BYTES

    oversized_body = prefix + (b"x" * (MAX_BODY_BYTES - len(prefix) - len(suffix) + 1)) + suffix
    assert len(oversized_body) == MAX_BODY_BYTES + 1

    with TestClient(app) as client:
        ok_resp = client.post(
            "/_test/listings",
            content=exact_body,
            headers={"Content-Type": "application/json"},
        )
        assert ok_resp.status_code == 200
        assert len(ok_resp.json()["raw_json"]) == MAX_BODY_BYTES

        too_large = client.post(
            "/_test/listings",
            content=oversized_body,
            headers={"Content-Type": "application/json"},
        )
        _assert_error_envelope(too_large, status_code=413, code="payload_too_large")


def test_http_streaming_body_limit_aborts_before_consuming_unbounded_stream() -> None:
    """Directly drive ASGI receive() without Content-Length to prove incremental bound."""
    app = _build_test_app()
    chunk_size = 256 * 1024  # 256 KiB
    total_chunks = 20  # 5 MiB total if fully consumed
    chunks_delivered = 0
    response_status: int | None = None
    response_body = bytearray()

    async def receive() -> dict[str, object]:
        nonlocal chunks_delivered
        if chunks_delivered < total_chunks:
            chunks_delivered += 1
            return {
                "type": "http.request",
                "body": b"a" * chunk_size,
                "more_body": chunks_delivered < total_chunks,
            }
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
        "method": "POST",
        "scheme": "http",
        "path": "/_test/listings",
        "raw_path": b"/_test/listings",
        "query_string": b"",
        "headers": [(b"content-type", b"application/json")],
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }

    asyncio.run(app(scope, receive, send))

    assert response_status == 413
    assert json.loads(response_body.decode("utf-8"))["error"]["code"] == "payload_too_large"
    # 4 chunks = 1 MiB, 5th chunk crosses 1 MiB and aborts immediately without reading 6..20.
    assert chunks_delivered == 5


def test_http_huge_content_length_header_returns_413_without_reading_body() -> None:
    app = _build_test_app()
    chunks_delivered = 0
    response_status: int | None = None
    response_body = bytearray()

    async def receive() -> dict[str, object]:
        nonlocal chunks_delivered
        chunks_delivered += 1
        return {"type": "http.request", "body": b"{}", "more_body": False}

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
        "method": "POST",
        "scheme": "http",
        "path": "/_test/listings",
        "raw_path": b"/_test/listings",
        "query_string": b"",
        "headers": [
            (b"content-type", b"application/json"),
            (b"content-length", b"9" * 5000),
        ],
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }

    asyncio.run(app(scope, receive, send))

    assert response_status == 413
    assert json.loads(response_body.decode("utf-8"))["error"]["code"] == "payload_too_large"
    assert chunks_delivered == 0


# ---------------------------------------------------------------------------
# Listing submission parsing, unknown fields, Content-Type, Idempotency-Key
# ---------------------------------------------------------------------------


def test_http_listing_submission_preserves_raw_json_unknown_fields_and_idempotency_key() -> None:
    app = _build_test_app()
    raw_body = (
        b'{\n'
        b'  "seller_id": "s-1001",\n'
        b'  "category_id": "c-phones",\n'
        b'  "title": "   ",\n'
        b'  "description": "",\n'
        b'  "price_vnd": 9223372036854775807,\n'
        b'  "extra_big": 9007199254740993\n'
        b'}'
    )

    with TestClient(app) as client:
        # Omitted Content-Type is explicitly allowed.
        resp = client.post(
            "/_test/listings",
            content=raw_body,
            headers={"Idempotency-Key": "Req-Key_01"},
        )

    assert resp.status_code == 200
    body = resp.json()
    assert body["title"] == "   "
    assert body["description"] == ""
    assert body["price_vnd"] == 9223372036854775807
    assert body["raw_json"] == raw_body.decode("utf-8")
    assert body["extra_big_raw"] == "9007199254740993"
    assert body["idempotency_key"] == "Req-Key_01"


@pytest.mark.parametrize(
    "content_type",
    [
        "application/json",
        "application/json; charset=utf-8",
        'APPLICATION/JSON; CHARSET="UTF-8"',
        "text/plain",
    ],
)
def test_http_content_type_policy_accepts_documented_values(content_type: str) -> None:
    app = _build_test_app()
    with TestClient(app) as client:
        resp = client.post(
            "/_test/listings",
            content=_valid_listing_bytes(),
            headers={"Content-Type": content_type},
        )
    assert resp.status_code == 200


def test_http_content_type_rejects_non_utf8_charset_without_leaking_input() -> None:
    app = _build_test_app()
    secret_charset = "secret-latin-charset-999"
    with TestClient(app) as client:
        resp = client.post(
            "/_test/listings",
            content=_valid_listing_bytes(),
            headers={"Content-Type": f"application/json; charset={secret_charset}"},
        )
    msg = _assert_error_envelope(resp, status_code=400, code="invalid_request")
    assert secret_charset not in msg
    assert secret_charset not in resp.text


@pytest.mark.parametrize(
    "dup_headers",
    [
        [
            (b"idempotency-key", b"SUPER-SECRET-DUP-KEY"),
            (b"idempotency-key", b"SUPER-SECRET-DUP-KEY"),
        ],
        [
            (b"idempotency-key", b"SUPER-SECRET-DUP-KEY"),
            (b"Idempotency-Key", b"SUPER-SECRET-DUP-KEY"),
        ],
        [(b"idempotency-key", b"key-1"), (b"idempotency-key", b"key-2")],
    ],
)
def test_http_duplicate_idempotency_key_headers_rejected_with_invalid_idempotency_key(
    dup_headers: list[tuple[bytes, bytes]],
) -> None:
    app = _build_test_app()
    response_status: int | None = None
    response_body = bytearray()

    async def receive() -> dict[str, object]:
        return {"type": "http.request", "body": _valid_listing_bytes(), "more_body": False}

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
        "method": "POST",
        "scheme": "http",
        "path": "/_test/listings",
        "raw_path": b"/_test/listings",
        "query_string": b"",
        "headers": [(b"content-type", b"application/json"), *dup_headers],
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }

    asyncio.run(app(scope, receive, send))

    assert response_status == 400
    payload = json.loads(response_body.decode("utf-8"))
    assert payload["error"]["code"] == "invalid_idempotency_key"
    assert "SUPER-SECRET-DUP-KEY" not in response_body.decode("utf-8")


def test_http_non_ascii_idempotency_key_bytes_rejected_without_leakage() -> None:
    app = _build_test_app()
    response_status: int | None = None
    response_body = bytearray()

    async def receive() -> dict[str, object]:
        return {"type": "http.request", "body": _valid_listing_bytes(), "more_body": False}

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
        "method": "POST",
        "scheme": "http",
        "path": "/_test/listings",
        "raw_path": b"/_test/listings",
        "query_string": b"",
        "headers": [
            (b"content-type", b"application/json"),
            (b"idempotency-key", b"secret-\xc3\xa9"),
        ],
        "client": ("127.0.0.1", 12345),
        "server": ("testserver", 80),
    }

    asyncio.run(app(scope, receive, send))

    assert response_status == 400
    payload = json.loads(response_body.decode("utf-8"))
    assert payload["error"]["code"] == "invalid_idempotency_key"
    assert "secret" not in response_body.decode("utf-8")


@pytest.mark.parametrize(
    "bad_key",
    [
        "",
        "k" * 129,
        "bad,key",
        "bad key",
        "bad\tkey",
    ],
)
def test_http_invalid_idempotency_key_returns_400_and_hides_raw_value(bad_key: str) -> None:
    app = _build_test_app()
    with TestClient(app) as client:
        resp = client.post(
            "/_test/listings",
            content=_valid_listing_bytes(),
            headers={"Idempotency-Key": bad_key},
        )
    _assert_error_envelope(resp, status_code=400, code="invalid_idempotency_key")
    if bad_key:
        assert bad_key not in resp.text


# ---------------------------------------------------------------------------
# Query params, UUID path params, Human decision endpoint
# ---------------------------------------------------------------------------


def test_http_query_validation_and_unknown_param_handling() -> None:
    app = _build_test_app()
    with TestClient(app) as client:
        ok = client.get("/_test/listings?seller_id=&status=published&limit=100&extra=1&extra=2")
        assert ok.status_code == 200
        assert ok.json() == {"seller_id": "", "status": "published", "limit": 100}

        defaults = client.get("/_test/listings")
        assert defaults.status_code == 200
        assert defaults.json() == {"seller_id": None, "status": None, "limit": 20}

        bad_status = client.get("/_test/listings?status=SECRET_BAD_STATUS")
        _assert_error_envelope(bad_status, status_code=400, code="invalid_query")
        assert "SECRET_BAD_STATUS" not in bad_status.text

        bad_limit = client.get("/_test/listings?limit=0")
        _assert_error_envelope(bad_limit, status_code=400, code="invalid_query")

        repeated = client.get("/_test/listings?limit=10&limit=20")
        _assert_error_envelope(repeated, status_code=400, code="invalid_query")


def test_http_uuid_path_validation_maps_malformed_to_404_listing_not_found() -> None:
    app = _build_test_app()
    valid_uuid = "550e8400-e29b-41d4-a716-446655440000"
    secret_bad_id = "SECRET-NOT-A-UUID-999"

    with TestClient(app) as client:
        ok = client.get(f"/_test/listings/{valid_uuid}")
        assert ok.status_code == 200
        assert ok.json() == {"id": valid_uuid}

        bad = client.get(f"/_test/listings/{secret_bad_id}")
        _assert_error_envelope(bad, status_code=404, code="listing_not_found")
        assert secret_bad_id not in bad.text


def test_http_human_decision_validation_and_note_semantics() -> None:
    app = _build_test_app()
    valid_uuid = "550e8400-e29b-41d4-a716-446655440000"

    with TestClient(app) as client:
        omitted = client.post(
            f"/_test/listings/{valid_uuid}/decision",
            content=b'{"decision": "reject", "moderator_id": ""}',
        )
        assert omitted.status_code == 200
        assert omitted.json() == {
            "id": valid_uuid,
            "decision": "reject",
            "moderator_id": "",
            "note": None,
            "has_note": False,
        }

        empty_note = client.post(
            f"/_test/listings/{valid_uuid}/decision",
            content=b'{"decision": "approve", "moderator_id": "m-1", "note": ""}',
        )
        assert empty_note.status_code == 200
        assert empty_note.json() == {
            "id": valid_uuid,
            "decision": "approve",
            "moderator_id": "m-1",
            "note": "",
            "has_note": True,
        }

        null_note = client.post(
            f"/_test/listings/{valid_uuid}/decision",
            content=b'{"decision": "approve", "moderator_id": "m-1", "note": null}',
        )
        _assert_error_envelope(null_note, status_code=400, code="invalid_request")

        bad_uuid = client.post(
            "/_test/listings/bad-uuid/decision",
            content=b'{"decision": "approve", "moderator_id": "m-1"}',
        )
        _assert_error_envelope(bad_uuid, status_code=404, code="listing_not_found")


# ---------------------------------------------------------------------------
# No sensitive leakage (4xx & 500) + Health & unimplemented route regressions
# ---------------------------------------------------------------------------


def test_http_unhandled_exception_returns_500_internal_error_without_leakage() -> None:
    app = _build_test_app()
    with TestClient(app, raise_server_exceptions=False) as client:
        resp = client.get("/_test/boom")

    _assert_error_envelope(resp, status_code=500, code="internal_error")
    assert "postgresql://" not in resp.text
    assert "secret_pass" not in resp.text
    assert "SELECT" not in resp.text
    assert "RuntimeError" not in resp.text
    assert "Traceback" not in resp.text


def test_http_validation_errors_never_leak_raw_user_inputs() -> None:
    app = _build_test_app()
    secret = "TOP_SECRET_INPUT_TOKEN_XYZ"
    with TestClient(app) as client:
        # Duplicate key must not echo key name.
        dup = client.post(
            "/_test/listings",
            content=f'{{"{secret}": 1, "{secret}": 2}}'.encode(),
        )
        _assert_error_envelope(dup, status_code=400, code="invalid_request")
        assert secret not in dup.text

        # FastAPI RequestValidationError fallback must also strip raw inputs.
        bad_q = client.get(f"/_test/typed-query?count={secret}")
        _assert_error_envelope(bad_q, status_code=400, code="invalid_query")
        assert secret not in bad_q.text


def test_production_app_preserves_health_and_unconfigured_service_errors() -> None:
    app = create_app(health_service=HealthService(_StubReadinessChecker(ready=True)))
    valid_decision = b'{"decision": "approve", "moderator_id": "mod-1"}'
    with TestClient(app) as client:
        assert client.get("/livez").status_code == 200
        assert client.get("/livez").json() == {"status": "ok"}
        assert client.get("/readyz").status_code == 200
        assert client.get("/readyz").json() == {"status": "ok"}

        for method, path, body, expected_status, expected_code in (
            ("GET", "/v1/listings", None, 503, "service_unavailable"),
            (
                "GET",
                "/v1/listings/550e8400-e29b-41d4-a716-446655440000",
                None,
                503,
                "service_unavailable",
            ),
            ("GET", "/v1/listings/not-a-uuid", None, 404, "listing_not_found"),
            (
                "POST",
                "/v1/listings/550e8400-e29b-41d4-a716-446655440000/decision",
                valid_decision,
                503,
                "service_unavailable",
            ),
            (
                "POST",
                "/v1/listings/not-a-uuid/decision",
                valid_decision,
                404,
                "listing_not_found",
            ),
            ("GET", "/v1/does-not-exist", None, 404, "not_found"),
        ):
            resp = client.request(method, path, content=body)
            _assert_error_envelope(resp, status_code=expected_status, code=expected_code)

    unready_app = create_app(health_service=HealthService(_StubReadinessChecker(ready=False)))
    with TestClient(unready_app) as client:
        assert client.get("/livez").status_code == 200
        assert client.get("/readyz").status_code == 503
        assert client.get("/readyz").json() == {"status": "not_ready"}
