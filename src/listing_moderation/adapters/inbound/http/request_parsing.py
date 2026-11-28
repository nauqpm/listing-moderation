from uuid import UUID

from fastapi import Request

from listing_moderation.adapters.inbound.http.errors import PayloadTooLargeError
from listing_moderation.adapters.inbound.http.json_parser import (
    MAX_BODY_BYTES,
    MAX_JSON_DEPTH,
    ParsedJsonObject,
    parse_strict_json_bytes,
)
from listing_moderation.adapters.inbound.http.validation import (
    ValidatedHumanDecisionRequest,
    ValidatedListingQuery,
    ValidatedListingRequest,
    parse_listing_id,
    validate_content_type_headers,
    validate_human_decision_payload,
    validate_idempotency_key_headers,
    validate_listing_payload,
    validate_listing_query_params,
)

_MAX_CONTENT_LENGTH_DIGITS = 20


def _get_header_values(request: Request, lower_name: bytes) -> list[str]:
    """Read all raw ASGI header occurrences case-insensitively without normalization."""
    raw_headers = request.scope.get("headers", ())
    return [
        raw_value.decode("latin-1")
        for raw_name, raw_value in raw_headers
        if raw_name.lower() == lower_name
    ]


async def read_bounded_body(
    request: Request,
    *,
    max_bytes: int = MAX_BODY_BYTES,
) -> bytes:
    """Read an HTTP request body while streaming, rejecting payloads > max_bytes with 413."""
    content_length_values = _get_header_values(request, b"content-length")
    if len(content_length_values) == 1:
        raw_length = content_length_values[0].strip()
        if (
            raw_length.isascii()
            and raw_length.isdigit()
            and (len(raw_length) > _MAX_CONTENT_LENGTH_DIGITS or int(raw_length) > max_bytes)
        ):
            raise PayloadTooLargeError()

    chunks: list[bytes] = []
    total = 0
    async for chunk in request.stream():
        if not chunk:
            continue
        total += len(chunk)
        if total > max_bytes:
            raise PayloadTooLargeError()
        chunks.append(chunk)
    return b"".join(chunks)


async def parse_json_object_body(
    request: Request,
    *,
    max_bytes: int = MAX_BODY_BYTES,
    max_depth: int = MAX_JSON_DEPTH,
) -> ParsedJsonObject:
    """Stream bounded bytes, validate Content-Type, and parse a strict top-level JSON object."""
    raw_bytes = await read_bounded_body(request, max_bytes=max_bytes)
    validate_content_type_headers(_get_header_values(request, b"content-type"))
    return parse_strict_json_bytes(raw_bytes, max_bytes=max_bytes, max_depth=max_depth)


async def parse_listing_request(request: Request) -> ValidatedListingRequest:
    """FastAPI dependency parsing and validating POST /v1/listings bodies."""
    parsed = await parse_json_object_body(request)
    return validate_listing_payload(parsed)


async def parse_human_decision_request(request: Request) -> ValidatedHumanDecisionRequest:
    """FastAPI dependency parsing and validating POST /v1/listings/{id}/decision bodies."""
    parsed = await parse_json_object_body(request)
    return validate_human_decision_payload(parsed)


def parse_idempotency_key(request: Request) -> str | None:
    """FastAPI dependency extracting and validating the optional Idempotency-Key header."""
    return validate_idempotency_key_headers(_get_header_values(request, b"idempotency-key"))


def parse_listing_query(request: Request) -> ValidatedListingQuery:
    """FastAPI dependency validating GET /v1/listings query parameters."""
    return validate_listing_query_params(request.query_params.multi_items())


def parse_listing_id_path(id: str) -> UUID:
    """FastAPI dependency validating `{id}` path parameters as canonical UUIDs (404 on error)."""
    return parse_listing_id(id)
