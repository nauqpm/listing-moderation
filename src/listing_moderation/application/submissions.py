from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID, uuid4

from listing_moderation.application.errors import (
    ApplicationError,
    DatabaseInternalError,
    DatabaseUnavailableError,
)
from listing_moderation.application.ports import (
    IdempotencyLookupResult,
    ListingSubmissionUnitOfWork,
)
from listing_moderation.domain.listings import ListingStatus


class SubmissionError(ApplicationError):
    """Base application error for listing submission failures."""


class JsonbRepresentabilityError(SubmissionError):
    """Raised when validated JSON cannot be represented by PostgreSQL JSONB."""


class IdempotencyConflictError(SubmissionError):
    """Raised when an existing Idempotency-Key is reused with a different JSONB payload."""


class UnknownSellerError(SubmissionError):
    """Raised when the referenced seller does not exist."""


class UnknownCategoryError(SubmissionError):
    """Raised when the referenced category does not exist."""


__all__ = [
    "DatabaseInternalError",
    "DatabaseUnavailableError",
    "IdempotencyConflictError",
    "JsonbRepresentabilityError",
    "ListingSubmissionService",
    "SubmissionError",
    "SubmissionOutcome",
    "SubmitListingCommand",
    "SubmitListingResult",
    "UnknownCategoryError",
    "UnknownSellerError",
]


class SubmissionOutcome(StrEnum):
    """Result classification for POST /v1/listings."""

    CREATED = "created"
    REPLAYED = "replayed"


@dataclass(frozen=True, slots=True)
class SubmitListingCommand:
    """Validated inbound command for listing submission."""

    seller_id: str
    category_id: str
    title: str
    description: str
    price_vnd: int
    raw_json: str
    idempotency_key: str | None = None


@dataclass(frozen=True, slots=True)
class SubmitListingResult:
    """Committed outcome of a listing submission or idempotent replay."""

    listing_id: UUID
    status: ListingStatus
    outcome: SubmissionOutcome


def _resolve_existing_match(match: IdempotencyLookupResult) -> SubmitListingResult:
    if not match.payload_matches:
        raise IdempotencyConflictError()
    return SubmitListingResult(
        listing_id=match.listing_id,
        status=match.status,
        outcome=SubmissionOutcome.REPLAYED,
    )


class ListingSubmissionService:
    """Application use case owning the submission transaction and validation precedence."""

    def __init__(
        self,
        uow: ListingSubmissionUnitOfWork,
        *,
        id_generator: Callable[[], UUID] = uuid4,
    ) -> None:
        self._uow = uow
        self._id_generator = id_generator

    def submit(self, command: SubmitListingCommand) -> SubmitListingResult:
        """Persist a new pending listing or resolve an existing idempotency key atomically.

        Precedence inside a single READ COMMITTED transaction:
        1. Validate PostgreSQL JSONB representability (for both keyed and unkeyed requests).
        2. For keyed requests, look up an existing committed idempotency key and compare
           full JSONB payloads inside PostgreSQL.
        3. Validate seller and category references for new submissions.
        4. Insert a new pending listing using ON CONFLICT (idempotency_key) DO NOTHING.
        5. If a concurrent winner claimed the key, resolve it via a fresh SELECT statement.
        """
        with self._uow.transaction() as tx:
            tx.validate_jsonb_representability(command.raw_json)

            if command.idempotency_key is not None:
                existing = tx.find_idempotency_match(
                    idempotency_key=command.idempotency_key,
                    raw_json=command.raw_json,
                )
                if existing is not None:
                    return _resolve_existing_match(existing)

            if not tx.seller_exists(command.seller_id):
                raise UnknownSellerError()
            if not tx.category_exists(command.category_id):
                raise UnknownCategoryError()

            listing_id = self._id_generator()
            inserted = tx.try_insert_pending_listing(
                listing_id=listing_id,
                seller_id=command.seller_id,
                category_id=command.category_id,
                title=command.title,
                description=command.description,
                price_vnd=command.price_vnd,
                idempotency_key=command.idempotency_key,
                raw_json=command.raw_json if command.idempotency_key is not None else None,
            )
            if inserted is not None:
                result = SubmitListingResult(
                    listing_id=inserted.id,
                    status=inserted.status,
                    outcome=SubmissionOutcome.CREATED,
                )
            else:
                if command.idempotency_key is None:
                    raise RuntimeError("Unkeyed listing insert unexpectedly returned no row.")
                # Separate SELECT under READ COMMITTED observes the committed concurrent winner.
                winner = tx.find_idempotency_match(
                    idempotency_key=command.idempotency_key,
                    raw_json=command.raw_json,
                )
                if winner is None:
                    raise RuntimeError("Idempotency conflict winner was not visible after retry.")
                result = _resolve_existing_match(winner)

        # Returned only after the transaction context manager commits without error.
        return result
