from dataclasses import dataclass
from uuid import UUID

from listing_moderation.application.ports import ListingQueryStore
from listing_moderation.domain.listings import ListingStatus, ListingView

LISTING_QUERY_DEFAULT_LIMIT = 20
LISTING_QUERY_MIN_LIMIT = 1
LISTING_QUERY_MAX_LIMIT = 100


@dataclass(frozen=True, slots=True)
class ListListingsQuery:
    """Validated inbound query for GET /v1/listings."""

    seller_id: str | None = None
    status: ListingStatus | None = None
    limit: int = LISTING_QUERY_DEFAULT_LIMIT


class ListingQueryService:
    """Read-only application use case for listing detail and collection queries."""

    def __init__(self, store: ListingQueryStore) -> None:
        self._store = store

    def get_listing(self, listing_id: UUID) -> ListingView | None:
        """Return a single committed listing read projection, or None if absent."""
        return self._store.get_by_id(listing_id)

    def list_listings(self, query: ListListingsQuery) -> list[ListingView]:
        """Return matching committed listing projections newest first (created_at DESC, id DESC)."""
        if not (LISTING_QUERY_MIN_LIMIT <= query.limit <= LISTING_QUERY_MAX_LIMIT):
            raise ValueError(
                f"Listing query limit must be between {LISTING_QUERY_MIN_LIMIT} "
                f"and {LISTING_QUERY_MAX_LIMIT}."
            )
        return self._store.list_listings(
            seller_id=query.seller_id,
            status=query.status,
            limit=query.limit,
        )
