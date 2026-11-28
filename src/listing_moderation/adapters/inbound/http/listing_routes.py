from typing import Annotated

from fastapi import APIRouter, Depends, Request, status
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse

from listing_moderation.adapters.inbound.http.errors import (
    IdempotencyConflictApiError,
    InternalServerApiError,
    InvalidRequestError,
    ServiceUnavailableApiError,
    UnknownCategoryApiError,
    UnknownSellerApiError,
)
from listing_moderation.adapters.inbound.http.request_parsing import (
    parse_idempotency_key,
    parse_listing_request,
)
from listing_moderation.adapters.inbound.http.schemas import (
    ErrorResponse,
    ListingAcceptedResponse,
)
from listing_moderation.adapters.inbound.http.validation import ValidatedListingRequest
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

router = APIRouter(tags=["listings"])


def get_submission_service(request: Request) -> ListingSubmissionService:
    service: ListingSubmissionService | None = getattr(
        request.app.state, "submission_service", None
    )
    if service is None:
        raise ServiceUnavailableApiError()
    return service


SubmissionServiceDep = Annotated[ListingSubmissionService, Depends(get_submission_service)]


@router.post(
    "/v1/listings",
    response_model=ListingAcceptedResponse,
    status_code=status.HTTP_202_ACCEPTED,
    responses={
        status.HTTP_200_OK: {"model": ListingAcceptedResponse},
        status.HTTP_400_BAD_REQUEST: {"model": ErrorResponse},
        status.HTTP_409_CONFLICT: {"model": ErrorResponse},
        status.HTTP_413_CONTENT_TOO_LARGE: {"model": ErrorResponse},
        422: {"model": ErrorResponse},
        status.HTTP_503_SERVICE_UNAVAILABLE: {"model": ErrorResponse},
        status.HTTP_500_INTERNAL_SERVER_ERROR: {"model": ErrorResponse},
    },
)
async def submit_listing(
    listing: Annotated[ValidatedListingRequest, Depends(parse_listing_request)],
    idempotency_key: Annotated[str | None, Depends(parse_idempotency_key)],
    submission_service: SubmissionServiceDep,
) -> JSONResponse:
    """Accept a listing for asynchronous moderation or resolve an idempotent replay."""
    command = SubmitListingCommand(
        seller_id=listing.seller_id,
        category_id=listing.category_id,
        title=listing.title,
        description=listing.description,
        price_vnd=listing.price_vnd,
        raw_json=listing.raw_json,
        idempotency_key=idempotency_key,
    )
    try:
        result = await run_in_threadpool(submission_service.submit, command)
    except JsonbRepresentabilityError:
        raise InvalidRequestError(
            "Request body cannot be represented as PostgreSQL JSONB."
        ) from None
    except IdempotencyConflictError:
        raise IdempotencyConflictApiError() from None
    except UnknownSellerError:
        raise UnknownSellerApiError() from None
    except UnknownCategoryError:
        raise UnknownCategoryApiError() from None
    except DatabaseUnavailableError:
        raise ServiceUnavailableApiError() from None
    except DatabaseInternalError:
        raise InternalServerApiError() from None

    http_status = (
        status.HTTP_202_ACCEPTED
        if result.outcome is SubmissionOutcome.CREATED
        else status.HTTP_200_OK
    )
    payload = ListingAcceptedResponse(id=str(result.listing_id), status=result.status)
    return JSONResponse(status_code=http_status, content=payload.model_dump(mode="json"))
