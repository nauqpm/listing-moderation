from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, Request, status
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse

from listing_moderation.adapters.inbound.http.errors import (
    IdempotencyConflictApiError,
    InternalServerApiError,
    InvalidRequestError,
    ListingNotFoundError,
    ServiceUnavailableApiError,
    UnknownCategoryApiError,
    UnknownSellerApiError,
)
from listing_moderation.adapters.inbound.http.request_parsing import (
    parse_idempotency_key,
    parse_listing_id_path,
    parse_listing_query,
    parse_listing_request,
)
from listing_moderation.adapters.inbound.http.schemas import (
    ErrorResponse,
    ListingAcceptedResponse,
    ListingCollectionResponse,
    ListingResponse,
)
from listing_moderation.adapters.inbound.http.validation import (
    ValidatedListingQuery,
    ValidatedListingRequest,
)
from listing_moderation.application.errors import (
    DatabaseInternalError,
    DatabaseUnavailableError,
)
from listing_moderation.application.queries import (
    ListingQueryService,
    ListListingsQuery,
)
from listing_moderation.application.submissions import (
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


def get_query_service(request: Request) -> ListingQueryService:
    service: ListingQueryService | None = getattr(request.app.state, "query_service", None)
    if service is None:
        raise ServiceUnavailableApiError()
    return service


SubmissionServiceDep = Annotated[ListingSubmissionService, Depends(get_submission_service)]
QueryServiceDep = Annotated[ListingQueryService, Depends(get_query_service)]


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


@router.get(
    "/v1/listings",
    response_model=ListingCollectionResponse,
    status_code=status.HTTP_200_OK,
    responses={
        status.HTTP_400_BAD_REQUEST: {"model": ErrorResponse},
        status.HTTP_503_SERVICE_UNAVAILABLE: {"model": ErrorResponse},
        status.HTTP_500_INTERNAL_SERVER_ERROR: {"model": ErrorResponse},
    },
)
async def list_listings(
    query: Annotated[ValidatedListingQuery, Depends(parse_listing_query)],
    query_service: QueryServiceDep,
) -> JSONResponse:
    """List committed listings newest first with optional seller and status filters."""
    app_query = ListListingsQuery(
        seller_id=query.seller_id,
        status=query.status,
        limit=query.limit,
    )
    try:
        items = await run_in_threadpool(query_service.list_listings, app_query)
    except DatabaseUnavailableError:
        raise ServiceUnavailableApiError() from None
    except DatabaseInternalError:
        raise InternalServerApiError() from None

    payload = ListingCollectionResponse(
        items=[ListingResponse.from_record(item) for item in items]
    )
    return JSONResponse(status_code=status.HTTP_200_OK, content=payload.model_dump(mode="json"))


@router.get(
    "/v1/listings/{id}",
    response_model=ListingResponse,
    status_code=status.HTTP_200_OK,
    responses={
        status.HTTP_404_NOT_FOUND: {"model": ErrorResponse},
        status.HTTP_503_SERVICE_UNAVAILABLE: {"model": ErrorResponse},
        status.HTTP_500_INTERNAL_SERVER_ERROR: {"model": ErrorResponse},
    },
)
async def get_listing(
    listing_id: Annotated[UUID, Depends(parse_listing_id_path)],
    query_service: QueryServiceDep,
) -> JSONResponse:
    """Fetch a single committed listing and its current moderation decision."""
    try:
        listing = await run_in_threadpool(query_service.get_listing, listing_id)
    except DatabaseUnavailableError:
        raise ServiceUnavailableApiError() from None
    except DatabaseInternalError:
        raise InternalServerApiError() from None

    if listing is None:
        raise ListingNotFoundError()

    payload = ListingResponse.from_record(listing)
    return JSONResponse(status_code=status.HTTP_200_OK, content=payload.model_dump(mode="json"))
