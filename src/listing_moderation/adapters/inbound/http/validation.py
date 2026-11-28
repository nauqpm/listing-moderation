import re
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from listing_moderation.adapters.inbound.http.errors import (
    InvalidIdempotencyKeyError,
    InvalidQueryError,
    InvalidRequestError,
    ListingNotFoundError,
)
from listing_moderation.adapters.inbound.http.json_parser import (
    JsonNumber,
    JsonValue,
    ParsedJsonObject,
)
from listing_moderation.domain.listings import ListingStatus

TITLE_MIN_LENGTH = 1
TITLE_MAX_LENGTH = 200
DESCRIPTION_MIN_LENGTH = 0
DESCRIPTION_MAX_LENGTH = 5000
PRICE_VND_MIN = 0
PRICE_VND_MAX = 9_223_372_036_854_775_807
_PRICE_VND_MAX_DIGITS = len(str(PRICE_VND_MAX))  # 19

IDEMPOTENCY_KEY_MIN_LENGTH = 1
IDEMPOTENCY_KEY_MAX_LENGTH = 128

LISTING_LIMIT_DEFAULT = 20
LISTING_LIMIT_MIN = 1
LISTING_LIMIT_MAX = 100
_LISTING_LIMIT_MAX_DIGITS = len(str(LISTING_LIMIT_MAX))  # 3

_RECOGNIZED_LISTING_QUERY_PARAMS: frozenset[str] = frozenset({"seller_id", "status", "limit"})
_VALID_STATUS_VALUES: frozenset[str] = frozenset(status.value for status in ListingStatus)
_STRICT_POSITIVE_INT_RE = re.compile(r"[1-9][0-9]*")
_CANONICAL_UUID_RE = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)


class HumanDecisionAction(StrEnum):
    """Inbound moderator action values from openapi.yaml."""

    APPROVE = "approve"
    REJECT = "reject"


@dataclass(frozen=True, slots=True)
class ValidatedListingRequest:
    """Validated POST /v1/listings request retaining raw JSON and unknown fields."""

    seller_id: str
    category_id: str
    title: str
    description: str
    price_vnd: int
    raw_json: str
    payload: dict[str, JsonValue]


@dataclass(frozen=True, slots=True)
class ValidatedHumanDecisionRequest:
    """Validated POST /v1/listings/{id}/decision request.

    `note` is None iff omitted from the payload; an explicitly supplied empty
    string is preserved as `""`. Explicit JSON `null` is rejected.
    """

    decision: HumanDecisionAction
    moderator_id: str
    note: str | None

    @property
    def has_note(self) -> bool:
        """True iff the caller explicitly supplied a `note` field."""
        return self.note is not None


@dataclass(frozen=True, slots=True)
class ValidatedListingQuery:
    """Validated GET /v1/listings query parameters."""

    seller_id: str | None
    status: ListingStatus | None
    limit: int


def _require_string(data: dict[str, JsonValue], field_name: str) -> str:
    if field_name not in data:
        raise InvalidRequestError(f"Missing required field '{field_name}'.")
    value = data[field_name]
    if not isinstance(value, str):
        raise InvalidRequestError(f"Field '{field_name}' must be a string.")
    return value


def _require_int64_nonnegative(data: dict[str, JsonValue], field_name: str) -> int:
    if field_name not in data:
        raise InvalidRequestError(f"Missing required field '{field_name}'.")
    value = data[field_name]
    if not isinstance(value, JsonNumber) or not value.is_lexical_integer:
        raise InvalidRequestError(
            f"Field '{field_name}' must be a non-negative 64-bit integer."
        )

    raw = value.raw
    if raw == "-0":
        return 0
    if raw.startswith("-"):
        raise InvalidRequestError(
            f"Field '{field_name}' must be between {PRICE_VND_MIN} and {PRICE_VND_MAX}."
        )
    if len(raw) > _PRICE_VND_MAX_DIGITS:
        raise InvalidRequestError(
            f"Field '{field_name}' must be between {PRICE_VND_MIN} and {PRICE_VND_MAX}."
        )
    try:
        parsed_int = int(raw)
    except ValueError as exc:
        raise InvalidRequestError(
            f"Field '{field_name}' must be a non-negative 64-bit integer."
        ) from exc

    if parsed_int < PRICE_VND_MIN or parsed_int > PRICE_VND_MAX:
        raise InvalidRequestError(
            f"Field '{field_name}' must be between {PRICE_VND_MIN} and {PRICE_VND_MAX}."
        )
    return parsed_int


def validate_listing_payload(parsed: ParsedJsonObject) -> ValidatedListingRequest:
    """Validate a parsed JSON object against the OpenAPI ListingRequest contract."""
    data = parsed.data
    seller_id = _require_string(data, "seller_id")
    category_id = _require_string(data, "category_id")
    title = _require_string(data, "title")
    description = _require_string(data, "description")
    price_vnd = _require_int64_nonnegative(data, "price_vnd")

    if not (TITLE_MIN_LENGTH <= len(title) <= TITLE_MAX_LENGTH):
        raise InvalidRequestError(
            f"Field 'title' length must be between {TITLE_MIN_LENGTH} and {TITLE_MAX_LENGTH}."
        )
    if not (DESCRIPTION_MIN_LENGTH <= len(description) <= DESCRIPTION_MAX_LENGTH):
        raise InvalidRequestError(
            "Field 'description' length must be between "
            f"{DESCRIPTION_MIN_LENGTH} and {DESCRIPTION_MAX_LENGTH}."
        )

    return ValidatedListingRequest(
        seller_id=seller_id,
        category_id=category_id,
        title=title,
        description=description,
        price_vnd=price_vnd,
        raw_json=parsed.raw_text,
        payload=data,
    )


def validate_human_decision_payload(
    parsed: ParsedJsonObject,
) -> ValidatedHumanDecisionRequest:
    """Validate a parsed JSON object against the OpenAPI human decision contract."""
    data = parsed.data
    raw_decision = _require_string(data, "decision")
    if raw_decision == HumanDecisionAction.APPROVE.value:
        decision = HumanDecisionAction.APPROVE
    elif raw_decision == HumanDecisionAction.REJECT.value:
        decision = HumanDecisionAction.REJECT
    else:
        raise InvalidRequestError("Field 'decision' must be 'approve' or 'reject'.")

    moderator_id = _require_string(data, "moderator_id")

    note: str | None = None
    if "note" in data:
        raw_note = data["note"]
        if not isinstance(raw_note, str):
            raise InvalidRequestError("Field 'note' must be a string when provided.")
        note = raw_note

    return ValidatedHumanDecisionRequest(
        decision=decision,
        moderator_id=moderator_id,
        note=note,
    )


def validate_idempotency_key_headers(values: Sequence[str]) -> str | None:
    """Validate optional Idempotency-Key header occurrences without normalization."""
    if not values:
        return None
    if len(values) > 1:
        raise InvalidIdempotencyKeyError(
            "Multiple Idempotency-Key headers are not allowed."
        )

    key = values[0]
    if not (IDEMPOTENCY_KEY_MIN_LENGTH <= len(key) <= IDEMPOTENCY_KEY_MAX_LENGTH):
        raise InvalidIdempotencyKeyError(
            "Idempotency-Key must be between 1 and 128 visible ASCII characters."
        )
    for ch in key:
        code = ord(ch)
        if code < 0x21 or code > 0x7E or ch == ",":
            raise InvalidIdempotencyKeyError(
                "Idempotency-Key must contain only visible ASCII characters "
                "excluding whitespace and commas."
            )
    return key


def validate_listing_query_params(
    items: Sequence[tuple[str, str]],
) -> ValidatedListingQuery:
    """Validate GET /v1/listings query parameters, ignoring unknown keys."""
    seen: dict[str, str] = {}
    for name, value in items:
        if name not in _RECOGNIZED_LISTING_QUERY_PARAMS:
            continue
        if name in seen:
            raise InvalidQueryError(f"Duplicate query parameter '{name}' is not allowed.")
        seen[name] = value

    seller_id: str | None = seen.get("seller_id")

    listing_status: ListingStatus | None = None
    if "status" in seen:
        raw_status = seen["status"]
        if raw_status not in _VALID_STATUS_VALUES:
            raise InvalidQueryError("Invalid 'status' query parameter.")
        listing_status = ListingStatus(raw_status)

    limit = LISTING_LIMIT_DEFAULT
    if "limit" in seen:
        raw_limit = seen["limit"]
        if (
            len(raw_limit) > _LISTING_LIMIT_MAX_DIGITS
            or _STRICT_POSITIVE_INT_RE.fullmatch(raw_limit) is None
        ):
            raise InvalidQueryError("Query parameter 'limit' must be an integer between 1 and 100.")
        limit = int(raw_limit)
        if not (LISTING_LIMIT_MIN <= limit <= LISTING_LIMIT_MAX):
            raise InvalidQueryError("Query parameter 'limit' must be an integer between 1 and 100.")

    return ValidatedListingQuery(
        seller_id=seller_id,
        status=listing_status,
        limit=limit,
    )


def parse_listing_id(raw_id: str) -> UUID:
    """Parse a canonical UUID path parameter or raise ListingNotFoundError (404)."""
    if _CANONICAL_UUID_RE.fullmatch(raw_id) is None:
        raise ListingNotFoundError()
    try:
        return UUID(raw_id)
    except ValueError as exc:
        raise ListingNotFoundError() from exc


def validate_content_type_headers(values: Sequence[str]) -> None:
    """Explicitly validate Content-Type without requiring it to be present.

    Policy:
    - Omitted (or empty) Content-Type is accepted so clients are not subject to
      an undocumented mandatory header requirement or undocumented HTTP 415.
    - Duplicate Content-Type headers are rejected with 400 invalid_request.
    - When Content-Type includes parameters, malformed parameters or any
      non-UTF-8 `charset` declaration is rejected with 400 invalid_request.
    """
    if not values:
        return
    if len(values) > 1:
        raise InvalidRequestError("Multiple Content-Type headers are not allowed.")

    header = values[0].strip()
    if not header:
        return

    parts = header.split(";")
    for raw_param in parts[1:]:
        param = raw_param.strip()
        if not param:
            continue
        if "=" not in param:
            raise InvalidRequestError("Malformed Content-Type header.")
        param_name, raw_param_value = param.split("=", 1)
        param_name = param_name.strip().lower()
        param_value = raw_param_value.strip()
        if len(param_value) >= 2 and param_value[0] == '"' and param_value[-1] == '"':
            param_value = param_value[1:-1]
        if param_name == "charset" and param_value.lower() != "utf-8":
            raise InvalidRequestError("Unsupported Content-Type charset; UTF-8 is required.")
