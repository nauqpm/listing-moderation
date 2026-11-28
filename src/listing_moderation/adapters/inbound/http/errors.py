import logging
from enum import StrEnum

from fastapi import FastAPI, Request, status
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from listing_moderation.adapters.inbound.http.schemas import ErrorDetail, ErrorResponse

logger = logging.getLogger(__name__)


class ErrorCode(StrEnum):
    """Canonical public HTTP error codes."""

    INVALID_REQUEST = "invalid_request"
    INVALID_IDEMPOTENCY_KEY = "invalid_idempotency_key"
    INVALID_QUERY = "invalid_query"
    LISTING_NOT_FOUND = "listing_not_found"
    IDEMPOTENCY_CONFLICT = "idempotency_conflict"
    INVALID_LISTING_STATUS = "invalid_listing_status"
    DUPLICATE_ACTIVE_LISTING = "duplicate_active_listing"
    PAYLOAD_TOO_LARGE = "payload_too_large"
    UNKNOWN_SELLER = "unknown_seller"
    UNKNOWN_CATEGORY = "unknown_category"
    NOT_FOUND = "not_found"
    METHOD_NOT_ALLOWED = "method_not_allowed"
    SERVICE_UNAVAILABLE = "service_unavailable"
    INTERNAL_ERROR = "internal_error"


class ApiError(Exception):
    """Base exception mapped to the standard public JSON error envelope."""

    status_code: int = status.HTTP_400_BAD_REQUEST
    code: ErrorCode = ErrorCode.INVALID_REQUEST
    default_message: str = "Invalid request."

    def __init__(
        self,
        message: str | None = None,
        *,
        status_code: int | None = None,
        code: ErrorCode | None = None,
    ) -> None:
        resolved_message = message if message is not None else self.default_message
        super().__init__(resolved_message)
        self.message = resolved_message
        if status_code is not None:
            self.status_code = status_code
        if code is not None:
            self.code = code


class InvalidRequestError(ApiError):
    """HTTP 400 error for malformed or invalid JSON/request payloads."""

    status_code = status.HTTP_400_BAD_REQUEST
    code = ErrorCode.INVALID_REQUEST
    default_message = "Invalid request."


class InvalidIdempotencyKeyError(ApiError):
    """HTTP 400 error for invalid or repeated Idempotency-Key headers."""

    status_code = status.HTTP_400_BAD_REQUEST
    code = ErrorCode.INVALID_IDEMPOTENCY_KEY
    default_message = "Invalid Idempotency-Key header."


class InvalidQueryError(ApiError):
    """HTTP 400 error for invalid or repeated listing query parameters."""

    status_code = status.HTTP_400_BAD_REQUEST
    code = ErrorCode.INVALID_QUERY
    default_message = "Invalid query parameters."


class ListingNotFoundError(ApiError):
    """HTTP 404 error for missing listings or malformed listing UUID paths."""

    status_code = status.HTTP_404_NOT_FOUND
    code = ErrorCode.LISTING_NOT_FOUND
    default_message = "Listing not found."


class PayloadTooLargeError(ApiError):
    """HTTP 413 error when the request body exceeds the 1 MiB transport limit."""

    status_code = status.HTTP_413_CONTENT_TOO_LARGE
    code = ErrorCode.PAYLOAD_TOO_LARGE
    default_message = "Request body exceeds maximum allowed size."


class IdempotencyConflictApiError(ApiError):
    """HTTP 409 error when an Idempotency-Key is reused with a different payload."""

    status_code = status.HTTP_409_CONFLICT
    code = ErrorCode.IDEMPOTENCY_CONFLICT
    default_message = "Idempotency-Key was already used with a different request payload."


class InvalidListingStatusApiError(ApiError):
    """HTTP 409 error when a listing is not awaiting human review."""

    status_code = status.HTTP_409_CONFLICT
    code = ErrorCode.INVALID_LISTING_STATUS
    default_message = "Listing is not awaiting human review."


class DuplicateActiveListingApiError(ApiError):
    """HTTP 409 error when approving a listing would duplicate an active listing."""

    status_code = status.HTTP_409_CONFLICT
    code = ErrorCode.DUPLICATE_ACTIVE_LISTING
    default_message = "An active duplicate listing already exists for this seller."


class UnknownSellerApiError(ApiError):
    """HTTP 422 error when the referenced seller_id does not exist."""

    status_code = 422
    code = ErrorCode.UNKNOWN_SELLER
    default_message = "Referenced seller does not exist."


class UnknownCategoryApiError(ApiError):
    """HTTP 422 error when the referenced category_id does not exist."""

    status_code = 422
    code = ErrorCode.UNKNOWN_CATEGORY
    default_message = "Referenced category does not exist."


class ServiceUnavailableApiError(ApiError):
    """HTTP 503 error when the database is temporarily unavailable."""

    status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    code = ErrorCode.SERVICE_UNAVAILABLE
    default_message = "Service temporarily unavailable."


class InternalServerApiError(ApiError):
    """HTTP 500 error for unexpected internal failures without leaking details."""

    status_code = status.HTTP_500_INTERNAL_SERVER_ERROR
    code = ErrorCode.INTERNAL_ERROR
    default_message = "Internal server error."


def error_json_response(
    status_code: int,
    code: ErrorCode | str,
    message: str,
) -> JSONResponse:
    """Build a JSONResponse using the OpenAPI Error envelope."""
    payload = ErrorResponse(error=ErrorDetail(code=str(code), message=message))
    return JSONResponse(status_code=status_code, content=payload.model_dump())


def _is_query_only_validation_error(exc: RequestValidationError) -> bool:
    errors = exc.errors()
    if not errors:
        return False
    return all(bool(err.get("loc")) and err["loc"][0] == "query" for err in errors)


def register_exception_handlers(app: FastAPI) -> None:
    """Attach uniform, non-leaking JSON error handlers to the FastAPI app."""

    @app.exception_handler(ApiError)
    async def _handle_api_error(_request: Request, exc: ApiError) -> JSONResponse:
        return error_json_response(exc.status_code, exc.code, exc.message)

    @app.exception_handler(RequestValidationError)
    async def _handle_request_validation_error(
        _request: Request,
        exc: RequestValidationError,
    ) -> JSONResponse:
        if _is_query_only_validation_error(exc):
            return error_json_response(
                status.HTTP_400_BAD_REQUEST,
                ErrorCode.INVALID_QUERY,
                "Invalid query parameters.",
            )
        return error_json_response(
            status.HTTP_400_BAD_REQUEST,
            ErrorCode.INVALID_REQUEST,
            "Invalid request.",
        )

    @app.exception_handler(StarletteHTTPException)
    async def _handle_http_exception(
        _request: Request,
        exc: StarletteHTTPException,
    ) -> JSONResponse:
        if exc.status_code == status.HTTP_404_NOT_FOUND:
            return error_json_response(
                status.HTTP_404_NOT_FOUND,
                ErrorCode.NOT_FOUND,
                "Not found.",
            )
        if exc.status_code == status.HTTP_405_METHOD_NOT_ALLOWED:
            return error_json_response(
                status.HTTP_405_METHOD_NOT_ALLOWED,
                ErrorCode.METHOD_NOT_ALLOWED,
                "Method not allowed.",
            )
        if exc.status_code == status.HTTP_413_CONTENT_TOO_LARGE:
            return error_json_response(
                status.HTTP_413_CONTENT_TOO_LARGE,
                ErrorCode.PAYLOAD_TOO_LARGE,
                "Request body exceeds maximum allowed size.",
            )
        if exc.status_code >= status.HTTP_500_INTERNAL_SERVER_ERROR:
            return error_json_response(
                status.HTTP_500_INTERNAL_SERVER_ERROR,
                ErrorCode.INTERNAL_ERROR,
                "Internal server error.",
            )
        return error_json_response(
            exc.status_code,
            ErrorCode.INVALID_REQUEST,
            "Invalid request.",
        )

    @app.exception_handler(Exception)
    async def _handle_unexpected_exception(
        _request: Request,
        exc: Exception,
    ) -> JSONResponse:
        # Log only exception class name to avoid leaking request bodies or credentials.
        logger.error("Unhandled HTTP exception: %s", type(exc).__name__)
        return error_json_response(
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            ErrorCode.INTERNAL_ERROR,
            "Internal server error.",
        )
