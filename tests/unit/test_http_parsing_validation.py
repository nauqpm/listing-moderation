from dataclasses import replace
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest

from listing_moderation.adapters.inbound.http.errors import (
    InvalidIdempotencyKeyError,
    InvalidQueryError,
    InvalidRequestError,
    ListingNotFoundError,
    PayloadTooLargeError,
)
from listing_moderation.adapters.inbound.http.json_parser import (
    MAX_BODY_BYTES,
    MAX_JSON_DEPTH,
    JsonNumber,
    JsonParseError,
    parse_strict_json_bytes,
    parse_strict_json_text,
)
from listing_moderation.adapters.inbound.http.schemas import (
    DecisionResponse,
    ErrorDetail,
    ErrorResponse,
    ListingAcceptedResponse,
    ListingCollectionResponse,
    ListingResponse,
    ReasonResponse,
)
from listing_moderation.adapters.inbound.http.validation import (
    PRICE_VND_MAX,
    HumanDecisionAction,
    parse_listing_id,
    validate_content_type_headers,
    validate_human_decision_payload,
    validate_idempotency_key_headers,
    validate_listing_payload,
    validate_listing_query_params,
)
from listing_moderation.domain.listings import (
    AutomatedOutcome,
    HumanOutcome,
    ListingRecord,
    ListingStatus,
)

pytestmark = pytest.mark.unit


def _valid_listing_json(**overrides: str) -> str:
    fields = {
        "seller_id": '"s-1001"',
        "category_id": '"c-phones"',
        "title": '"iPhone 15"',
        "description": '"Good condition"',
        "price_vnd": "6000000",
    }
    fields.update(overrides)
    body = ", ".join(f'"{k}": {v}' for k, v in fields.items())
    return "{" + body + "}"


# ---------------------------------------------------------------------------
# 1. Pure strict JSON parser
# ---------------------------------------------------------------------------


def test_parse_strict_json_accepts_empty_and_complex_objects() -> None:
    empty = parse_strict_json_text(" \t\r\n { } \n ")
    assert empty.data == {}
    assert empty.raw_text == " \t\r\n { } \n "

    raw = (
        '{"str":"hello \\"world\\" \\/ \\\\ \\b\\f\\n\\r\\t \\u0041 \\uD83D\\uDE00",'
        '"bools":[true,false,null],"nums":[0,-0,42,-7,1.5,1e20,9007199254740993]}'
    )
    parsed = parse_strict_json_text(raw)
    assert parsed.raw_text == raw
    assert parsed.data["str"] == 'hello "world" / \\ \b\f\n\r\t A 😀'
    assert parsed.data["bools"] == [True, False, None]
    assert parsed.data["nums"] == [
        JsonNumber("0"),
        JsonNumber("-0"),
        JsonNumber("42"),
        JsonNumber("-7"),
        JsonNumber("1.5"),
        JsonNumber("1e20"),
        JsonNumber("9007199254740993"),
    ]


@pytest.mark.parametrize(
    "raw_bytes",
    [
        b"\xff\xfe",
        b'{"a": "\xc3"}',
        b'{"a": "\xe2\x82"}',
        b'{"a": "\xed\xa0\x80"}',  # UTF-8 encoded lone surrogate
        b"\xef\xbb\xbf{}",  # UTF-8 BOM
    ],
)
def test_parse_strict_json_bytes_rejects_invalid_utf8_and_bom(raw_bytes: bytes) -> None:
    with pytest.raises(JsonParseError):
        parse_strict_json_bytes(raw_bytes)


def test_parse_strict_json_bytes_enforces_exact_1mib_boundary() -> None:
    prefix = b'{"x":"'
    suffix = b'"}'
    exact = prefix + (b"a" * (MAX_BODY_BYTES - len(prefix) - len(suffix))) + suffix
    assert len(exact) == MAX_BODY_BYTES

    parsed = parse_strict_json_bytes(exact)
    assert len(parsed.raw_text) == MAX_BODY_BYTES

    oversized = prefix + (b"a" * (MAX_BODY_BYTES - len(prefix) - len(suffix) + 1)) + suffix
    assert len(oversized) == MAX_BODY_BYTES + 1
    with pytest.raises(PayloadTooLargeError):
        parse_strict_json_bytes(oversized)


@pytest.mark.parametrize(
    "raw_text",
    [
        "",
        "   ",
        "[]",
        "123",
        '"hello"',
        "true",
        "false",
        "null",
        "{}{}",
        "{},",
        "{} 1",
        '{"a": 1,}',
        '{"a": [1,]}',
        "{,}",
        "{'a': 1}",
        '{a: 1}',
        '{1: "a"}',
        '{"a" 1}',
        '{"a":}',
        '{"a": 1 "b": 2}',
        '{"a": [1 2]}',
        '{"a": NaN}',
        '{"a": Infinity}',
        '{"a": -Infinity}',
        '{"a": 01}',
        '{"a": -01}',
        '{"a": 00}',
        '{"a": +1}',
        '{"a": .5}',
        '{"a": 1.}',
        '{"a": 1.e2}',
        '{"a": 1e}',
        '{"a": 1e+}',
        '{"a": 1e-}',
        '{"a": -}',
        '{"a": 1_000}',
        '{"a": true1}',
        '{"a": falsex}',
        '{"a": null0}',
        '{"a": "unterminated',
        '{"a": "\\x41"}',
        '{"a": "\\a"}',
        '{"a": "\\u123"}',
        '{"a": "\\u123G"}',
        '{"a": "raw\nnewline"}',
        '{"a": "raw\ttab"}',
        '{"a": "raw\x01ctrl"}',
    ],
)
def test_parse_strict_json_rejects_malformed_and_non_object_inputs(raw_text: str) -> None:
    with pytest.raises(JsonParseError):
        parse_strict_json_text(raw_text)


@pytest.mark.parametrize(
    "raw_text",
    [
        '{"a": "\x00"}',
        '{"a": "\\u0000"}',
        '{"a\\u0000b": 1}',
        '{"nested": {"k": "x\\u0000y"}}',
        "{}\x00",
        '{"a": "\\uD800"}',
        '{"a": "\\uD800a"}',
        '{"a": "\\uD800\\u0041"}',
        '{"a": "\\uD800\\uD800"}',
        '{"a": "\\uDC00"}',
        '{"a": "\\uDFFF"}',
        '{"a": "\\uDE00\\uD83D"}',
        '{"a": "\ud800"}',
        '{"\udc00": 1}',
    ],
)
def test_parse_strict_json_rejects_nul_and_unpaired_surrogates(raw_text: str) -> None:
    with pytest.raises(JsonParseError):
        parse_strict_json_text(raw_text)


@pytest.mark.parametrize(
    "raw_text",
    [
        '{"a": 1, "a": 2}',
        '{"a": 1, "\\u0061": 2}',
        '{"a/b": 1, "a\\/b": 2}',
        '{"😀": 1, "\\uD83D\\uDE00": 2}',
        '{"outer": {"x": 1, "x": 2}}',
        '{"outer": {"é": 1, "\\u00e9": 2}}',
        '{"arr": [{"k": 1, "\\u006b": 2}]}',
    ],
)
def test_parse_strict_json_rejects_duplicate_keys_including_escaped_equivalents(
    raw_text: str,
) -> None:
    with pytest.raises(JsonParseError):
        parse_strict_json_text(raw_text)


def test_parse_strict_json_allows_same_key_in_different_objects() -> None:
    parsed = parse_strict_json_text('{"k": {"k": 1}, "other": {"k": 2}}')
    assert parsed.data == {
        "k": {"k": JsonNumber("1")},
        "other": {"k": JsonNumber("2")},
    }


def test_parse_strict_json_enforces_exact_depth_64_for_objects_arrays_and_siblings() -> None:
    # Root object is depth 1; 63 nested objects => total depth 64.
    obj_depth_64 = '{"a":' * (MAX_JSON_DEPTH - 1) + '{"leaf": 1}' + "}" * (MAX_JSON_DEPTH - 1)
    parsed_obj = parse_strict_json_text(obj_depth_64)
    assert parsed_obj.raw_text == obj_depth_64

    obj_depth_65 = '{"a":' * MAX_JSON_DEPTH + "{}" + "}" * MAX_JSON_DEPTH
    with pytest.raises(JsonParseError):
        parse_strict_json_text(obj_depth_65)

    # Root object (1) + 63 nested arrays => depth 64; primitives inside depth-64 array allowed.
    arr_depth_64 = (
        '{"a":'
        + "[" * (MAX_JSON_DEPTH - 1)
        + '1,"ok",true,null'
        + "]" * (MAX_JSON_DEPTH - 1)
        + "}"
    )
    parsed_arr = parse_strict_json_text(arr_depth_64)
    assert parsed_arr.raw_text == arr_depth_64

    arr_depth_65 = '{"a":' + "[" * MAX_JSON_DEPTH + "]" * MAX_JSON_DEPTH + "}"
    with pytest.raises(JsonParseError):
        parse_strict_json_text(arr_depth_65)

    # Sibling depth-64 branches do not accumulate depth.
    branch = '{"a":' * (MAX_JSON_DEPTH - 2) + "{}" + "}" * (MAX_JSON_DEPTH - 2)
    siblings = '{"first":' + branch + ',"second":' + branch + "}"
    assert parse_strict_json_text(siblings).raw_text == siblings


def test_parse_strict_json_handles_extreme_nesting_and_huge_numbers_without_crashing() -> None:
    # Must fail cleanly with JsonParseError, never RecursionError.
    deep_nesting = '{"a":' * 5000 + "{}" + "}" * 5000
    with pytest.raises(JsonParseError):
        parse_strict_json_text(deep_nesting)

    # >4300-digit integers and huge exponents must parse losslessly without int/float failure.
    huge_int = "9" * 5000
    huge_exp = "1e999999999999"
    precise_dec = "0.123456789012345678901234567890123456789"
    raw = f'{{"huge_int": {huge_int}, "huge_exp": {huge_exp}, "dec": {precise_dec}}}'
    parsed = parse_strict_json_text(raw)
    assert parsed.raw_text == raw
    assert parsed.data["huge_int"] == JsonNumber(huge_int)
    assert parsed.data["huge_exp"] == JsonNumber(huge_exp)
    assert parsed.data["dec"] == JsonNumber(precise_dec)


# ---------------------------------------------------------------------------
# 2. Listing request validation
# ---------------------------------------------------------------------------


def test_validate_listing_payload_accepts_boundaries_empty_refs_and_unknown_fields() -> None:
    title_200 = "😀" * 200
    desc_5000 = "x" * 5000
    raw = (
        '{"seller_id": "", "category_id": "", "title": "   ", '
        '"description": "", "price_vnd": 0, '
        '"extra_big": 9007199254740993, "extra_dec": 1.0000000000000000001, '
        '"extra_nested": {"flag": true}}'
    )
    parsed = parse_strict_json_text(raw)
    validated = validate_listing_payload(parsed)

    assert validated.seller_id == ""
    assert validated.category_id == ""
    assert validated.title == "   "
    assert validated.description == ""
    assert validated.price_vnd == 0
    assert validated.raw_json == raw
    assert validated.payload["extra_big"] == JsonNumber("9007199254740993")
    assert validated.payload["extra_dec"] == JsonNumber("1.0000000000000000001")
    assert validated.payload["extra_nested"] == {"flag": True}

    # Max boundaries: title 200 code points, description 5000, price_vnd INT64_MAX.
    raw_max = (
        f'{{"seller_id": "s-1", "category_id": "c-1", "title": "{title_200}", '
        f'"description": "{desc_5000}", "price_vnd": {PRICE_VND_MAX}}}'
    )
    validated_max = validate_listing_payload(parse_strict_json_text(raw_max))
    assert validated_max.price_vnd == PRICE_VND_MAX
    assert len(validated_max.title) == 200
    assert len(validated_max.description) == 5000

    # Lexical -0 is equal to integer 0.
    validated_neg_zero = validate_listing_payload(
        parse_strict_json_text(_valid_listing_json(price_vnd="-0"))
    )
    assert validated_neg_zero.price_vnd == 0


@pytest.mark.parametrize(
    "price_literal",
    [
        "-1",
        str(PRICE_VND_MAX + 1),
        "9" * 5000,
        "0.0",
        "100.0",
        "100.5",
        "1e2",
        "1E2",
        "0e0",
        "1.0e2",
        "true",
        "false",
        '"100"',
        '"0"',
        "null",
        "[]",
        "{}",
    ],
)
def test_validate_listing_payload_rejects_invalid_price_vnd(price_literal: str) -> None:
    parsed = parse_strict_json_text(_valid_listing_json(price_vnd=price_literal))
    with pytest.raises(InvalidRequestError):
        validate_listing_payload(parsed)


@pytest.mark.parametrize(
    "raw_text",
    [
        '{"category_id":"c-1","title":"a","description":"","price_vnd":0}',
        '{"seller_id":"s-1","title":"a","description":"","price_vnd":0}',
        '{"seller_id":"s-1","category_id":"c-1","description":"","price_vnd":0}',
        '{"seller_id":"s-1","category_id":"c-1","title":"a","price_vnd":0}',
        '{"seller_id":"s-1","category_id":"c-1","title":"a","description":""}',
        _valid_listing_json(seller_id="123"),
        _valid_listing_json(seller_id="null"),
        _valid_listing_json(category_id="true"),
        _valid_listing_json(title='""'),
        _valid_listing_json(title=f'"{"a" * 201}"'),
        _valid_listing_json(title="123"),
        _valid_listing_json(description=f'"{"a" * 5001}"'),
        _valid_listing_json(description="null"),
    ],
)
def test_validate_listing_payload_rejects_missing_and_invalid_fields(raw_text: str) -> None:
    parsed = parse_strict_json_text(raw_text)
    with pytest.raises(InvalidRequestError):
        validate_listing_payload(parsed)


# ---------------------------------------------------------------------------
# 3. Idempotency-Key validation
# ---------------------------------------------------------------------------


def test_validate_idempotency_key_accepts_omitted_and_boundary_visible_ascii() -> None:
    assert validate_idempotency_key_headers([]) is None
    assert validate_idempotency_key_headers(["!"]) == "!"
    assert validate_idempotency_key_headers(["~"]) == "~"

    mixed = "Key-AbC_0123.456:789!~;="
    assert validate_idempotency_key_headers([mixed]) == mixed

    key_128 = "K" * 128
    assert validate_idempotency_key_headers([key_128]) == key_128


@pytest.mark.parametrize(
    "values",
    [
        [""],
        ["K" * 129],
        [" key"],
        ["key "],
        ["key value"],
        ["key\tvalue"],
        ["key,value"],
        ["key\x00value"],
        ["key\x1fvalue"],
        ["key\x7fvalue"],
        ["key-é"],
        ["key-\x80"],
        ["same-key", "same-key"],
        ["key-1", "key-2"],
    ],
)
def test_validate_idempotency_key_rejects_invalid_and_duplicate_values(
    values: list[str],
) -> None:
    with pytest.raises(InvalidIdempotencyKeyError):
        validate_idempotency_key_headers(values)


# ---------------------------------------------------------------------------
# 4. Query and path validation
# ---------------------------------------------------------------------------


def test_validate_listing_query_defaults_valid_filters_and_ignores_unknown() -> None:
    default_q = validate_listing_query_params([])
    assert default_q.seller_id is None
    assert default_q.status is None
    assert default_q.limit == 20

    empty_seller = validate_listing_query_params(
        [("seller_id", ""), ("status", "needs_human"), ("limit", "1"), ("foo", "1"), ("foo", "2")]
    )
    assert empty_seller.seller_id == ""
    assert empty_seller.status is ListingStatus.NEEDS_HUMAN
    assert empty_seller.limit == 1

    max_limit = validate_listing_query_params([("limit", "100")])
    assert max_limit.limit == 100

    for listing_status in ListingStatus:
        q = validate_listing_query_params([("status", listing_status.value)])
        assert q.status is listing_status


@pytest.mark.parametrize(
    "items",
    [
        [("status", "")],
        [("status", "PENDING")],
        [("status", " pending ")],
        [("status", "unknown")],
        [("limit", "")],
        [("limit", "0")],
        [("limit", "-1")],
        [("limit", "101")],
        [("limit", "01")],
        [("limit", "+10")],
        [("limit", "1_0")],
        [("limit", " 10 ")],
        [("limit", "10.0")],
        [("limit", "1e1")],
        [("limit", "abc")],
        [("limit", "٢٠")],
        [("limit", "9" * 5000)],
        [("seller_id", "s-1"), ("seller_id", "s-1")],
        [("status", "pending"), ("status", "published")],
        [("limit", "10"), ("limit", "20")],
    ],
)
def test_validate_listing_query_rejects_invalid_and_repeated_params(
    items: list[tuple[str, str]],
) -> None:
    with pytest.raises(InvalidQueryError):
        validate_listing_query_params(items)


def test_parse_listing_id_accepts_canonical_uuid_and_maps_malformed_to_404() -> None:
    lower = "550e8400-e29b-41d4-a716-446655440000"
    upper = "550E8400-E29B-41D4-A716-446655440000"
    assert parse_listing_id(lower) == UUID(lower)
    assert parse_listing_id(upper) == UUID(lower)


@pytest.mark.parametrize(
    "raw_id",
    [
        "",
        "listing-1",
        "not-a-uuid",
        "550e8400e29b41d4a716446655440000",  # missing hyphens
        "{550e8400-e29b-41d4-a716-446655440000}",
        "urn:uuid:550e8400-e29b-41d4-a716-446655440000",
        "550e8400-e29b-41d4-a716-446655440000\n",
        " 550e8400-e29b-41d4-a716-446655440000",
        "550e8400-e29b-41d4-a716-44665544000g",
    ],
)
def test_parse_listing_id_rejects_malformed_uuid_with_listing_not_found(raw_id: str) -> None:
    with pytest.raises(ListingNotFoundError):
        parse_listing_id(raw_id)


# ---------------------------------------------------------------------------
# 5. Human decision request validation
# ---------------------------------------------------------------------------


def test_validate_human_decision_distinguishes_omitted_and_empty_note() -> None:
    omitted = validate_human_decision_payload(
        parse_strict_json_text('{"decision": "reject", "moderator_id": ""}')
    )
    assert omitted.decision is HumanDecisionAction.REJECT
    assert omitted.moderator_id == ""
    assert omitted.note is None
    assert omitted.has_note is False

    empty_note = validate_human_decision_payload(
        parse_strict_json_text('{"decision": "approve", "moderator_id": "   ", "note": ""}')
    )
    assert empty_note.decision is HumanDecisionAction.APPROVE
    assert empty_note.moderator_id == "   "
    assert empty_note.note == ""
    assert empty_note.has_note is True

    with_note = validate_human_decision_payload(
        parse_strict_json_text(
            '{"decision": "approve", "moderator_id": "m-1", "note": "checked", "extra": 1}'
        )
    )
    assert with_note.note == "checked"
    assert with_note.has_note is True


@pytest.mark.parametrize(
    "raw_text",
    [
        '{"moderator_id": "m-1"}',
        '{"decision": "approve"}',
        '{"decision": "approved", "moderator_id": "m-1"}',
        '{"decision": "APPROVE", "moderator_id": "m-1"}',
        '{"decision": " approve ", "moderator_id": "m-1"}',
        '{"decision": null, "moderator_id": "m-1"}',
        '{"decision": "approve", "moderator_id": null}',
        '{"decision": "approve", "moderator_id": 123}',
        '{"decision": "approve", "moderator_id": "m-1", "note": null}',
        '{"decision": "reject", "moderator_id": "m-1", "note": 123}',
        '{"decision": "reject", "moderator_id": "m-1", "note": true}',
    ],
)
def test_validate_human_decision_rejects_invalid_payloads_and_null_note(raw_text: str) -> None:
    parsed = parse_strict_json_text(raw_text)
    with pytest.raises(InvalidRequestError):
        validate_human_decision_payload(parsed)


# ---------------------------------------------------------------------------
# 6. Content-Type policy and response schemas
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "headers",
    [
        [],
        [""],
        ["application/json"],
        ["application/json; charset=utf-8"],
        ['APPLICATION/JSON; CHARSET="UTF-8"'],
        ["application/problem+json; charset=utf-8; version=1"],
        ["text/plain"],
    ],
)
def test_validate_content_type_accepts_omitted_utf8_and_non_mandatory_media_types(
    headers: list[str],
) -> None:
    validate_content_type_headers(headers)


@pytest.mark.parametrize(
    "headers",
    [
        ["application/json", "application/json"],
        ["application/json; charset=latin-1"],
        ["application/json; charset=utf-16"],
        ["text/plain; charset=iso-8859-1"],
        ["application/json; invalidparam"],
    ],
)
def test_validate_content_type_rejects_duplicate_malformed_or_non_utf8_charset(
    headers: list[str],
) -> None:
    with pytest.raises(InvalidRequestError):
        validate_content_type_headers(headers)


def test_response_schemas_match_openapi_and_omit_absent_reason_detail() -> None:
    t0 = datetime(2026, 1, 1, 0, 0, 0, tzinfo=UTC)
    t1 = datetime(2026, 1, 1, 0, 1, 0, tzinfo=UTC)
    t2 = datetime(2026, 1, 1, 0, 2, 0, tzinfo=UTC)
    listing_id = uuid4()

    pending = ListingRecord(
        id=listing_id,
        seller_id="s-1001",
        category_id="c-phones",
        title="iPhone 15",
        description="Mint",
        price_vnd=6_000_000,
        status=ListingStatus.PENDING,
        created_at=t0,
        idempotency_key="secret-key",
        submission_payload={"secret": "internal"},
        normalized_title="iphone 15",
        normalized_description="mint",
        automated_outcome=None,
        automated_reasons=None,
        automated_decided_at=None,
        human_outcome=None,
        human_reasons=None,
        human_decided_at=None,
        published_at=None,
        expired_at=None,
        failure_count=0,
        next_attempt_at=None,
        last_error_code=None,
        last_failed_at=None,
        processing_blocked_at=None,
        retry_generation=0,
    )

    accepted = ListingAcceptedResponse.from_record(pending)
    assert accepted.model_dump(mode="json") == {"id": str(listing_id), "status": "pending"}

    pending_resp = ListingResponse.from_record(pending).model_dump(mode="json")
    assert set(pending_resp.keys()) == {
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
    assert pending_resp["decided_at"] is None
    assert pending_resp["decision"] is None
    assert "idempotency_key" not in pending_resp
    assert "submission_payload" not in pending_resp

    escalated = replace(
        pending,
        status=ListingStatus.NEEDS_HUMAN,
        automated_outcome=AutomatedOutcome.ESCALATED,
        automated_reasons=[{"rule_id": "R5", "message": "Unverified seller"}],
        automated_decided_at=t1,
    )
    escalated_dump = ListingResponse.from_record(escalated).model_dump(mode="json")
    assert escalated_dump["decision"] == {
        "outcome": "escalated",
        "reasons": [{"rule_id": "R5", "message": "Unverified seller"}],
    }
    # OpenAPI Reason.detail is not nullable and must be omitted when absent.
    assert "detail" not in escalated_dump["decision"]["reasons"][0]

    human_approved = replace(
        escalated,
        status=ListingStatus.PUBLISHED,
        human_outcome=HumanOutcome.APPROVED,
        human_reasons=[
            {
                "rule_id": "HUMAN",
                "message": "Approved by moderator",
                "detail": {"moderator_id": "mod-1", "note": "verified"},
            }
        ],
        human_decided_at=t2,
        published_at=t2,
    )
    approved_model = ListingResponse.from_record(human_approved)
    approved_dump = approved_model.model_dump(mode="json")
    assert approved_dump["status"] == "published"
    assert approved_dump["decided_at"] == t2.isoformat().replace("+00:00", "Z")
    assert approved_dump["decision"] == {
        "outcome": "approved",
        "reasons": [
            {
                "rule_id": "HUMAN",
                "message": "Approved by moderator",
                "detail": {"moderator_id": "mod-1", "note": "verified"},
            }
        ],
    }

    collection = ListingCollectionResponse(items=[approved_model]).model_dump(mode="json")
    assert list(collection.keys()) == ["items"]
    assert len(collection["items"]) == 1

    err = ErrorResponse(error=ErrorDetail(code="invalid_request", message="Invalid request."))
    assert err.model_dump(mode="json") == {
        "error": {"code": "invalid_request", "message": "Invalid request."}
    }
    assert ReasonResponse(rule_id="R2", message="Anomaly", detail={}).model_dump(mode="json") == {
        "rule_id": "R2",
        "message": "Anomaly",
        "detail": {},
    }
    assert DecisionResponse(
        outcome=AutomatedOutcome.REJECTED,
        reasons=[ReasonResponse(rule_id="R1", message='title contains "replica"')],
    ).model_dump(mode="json") == {
        "outcome": "rejected",
        "reasons": [{"rule_id": "R1", "message": 'title contains "replica"'}],
    }
