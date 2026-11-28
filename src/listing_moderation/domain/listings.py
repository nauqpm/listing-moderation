import unicodedata
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID


class ListingStatus(StrEnum):
    """Persisted lifecycle states for a listing row."""

    PENDING = "pending"
    AUTO_APPROVED = "auto_approved"
    AUTO_REJECTED = "auto_rejected"
    NEEDS_HUMAN = "needs_human"
    PUBLISHED = "published"
    REJECTED = "rejected"
    EXPIRED = "expired"


class AutomatedOutcome(StrEnum):
    """Persisted automated moderation phase outcomes."""

    APPROVED = "approved"
    REJECTED = "rejected"
    ESCALATED = "escalated"


class HumanOutcome(StrEnum):
    """Persisted human moderation phase outcomes."""

    APPROVED = "approved"
    REJECTED = "rejected"


ACTIVE_LISTING_STATUSES: frozenset[ListingStatus] = frozenset(
    {ListingStatus.AUTO_APPROVED, ListingStatus.PUBLISHED}
)


def normalize_duplicate_text(value: str) -> str:
    """Normalize listing text for duplicate-identity matching (R3).

    Applies NFC -> Unicode lowercase -> NFC, then collapses Unicode whitespace
    runs to a single ASCII space and trims leading/trailing whitespace.
    Preserves punctuation and accents, and intentionally excludes NFKC,
    casefolding, accent stripping, and fuzzy matching.
    """
    nfc = unicodedata.normalize("NFC", value)
    lowered = nfc.lower()
    recomposed = unicodedata.normalize("NFC", lowered)
    return " ".join(recomposed.split())


@dataclass(frozen=True, slots=True)
class DuplicateIdentity:
    """Exact seller/category/price plus normalized title/description identity for R3."""

    seller_id: str
    category_id: str
    price_vnd: int
    normalized_title: str
    normalized_description: str

    @classmethod
    def from_listing_content(
        cls,
        *,
        seller_id: str,
        category_id: str,
        price_vnd: int,
        title: str,
        description: str,
    ) -> "DuplicateIdentity":
        return cls(
            seller_id=seller_id,
            category_id=category_id,
            price_vnd=price_vnd,
            normalized_title=normalize_duplicate_text(title),
            normalized_description=normalize_duplicate_text(description),
        )


@dataclass(frozen=True, slots=True)
class ListingRecord:
    """Snapshot of a persisted 26-column listing row."""

    id: UUID
    seller_id: str
    category_id: str
    title: str
    description: str
    price_vnd: int
    status: ListingStatus
    created_at: datetime
    idempotency_key: str | None
    submission_payload: dict[str, Any] | None
    normalized_title: str
    normalized_description: str
    automated_outcome: AutomatedOutcome | None
    automated_reasons: list[dict[str, Any]] | None
    automated_decided_at: datetime | None
    human_outcome: HumanOutcome | None
    human_reasons: list[dict[str, Any]] | None
    human_decided_at: datetime | None
    published_at: datetime | None
    expired_at: datetime | None
    failure_count: int
    next_attempt_at: datetime | None
    last_error_code: str | None
    last_failed_at: datetime | None
    processing_blocked_at: datetime | None
    retry_generation: int

    @property
    def current_outcome(self) -> HumanOutcome | AutomatedOutcome | None:
        """Derive current outcome from human result when present, else automated."""
        if self.human_outcome is not None:
            return self.human_outcome
        return self.automated_outcome

    @property
    def current_reasons(self) -> list[dict[str, Any]] | None:
        """Derive current reasons from human result when present, else automated."""
        if self.human_reasons is not None:
            return self.human_reasons
        return self.automated_reasons

    @property
    def current_decided_at(self) -> datetime | None:
        """Derive decided_at from human result when present, else automated."""
        if self.human_decided_at is not None:
            return self.human_decided_at
        return self.automated_decided_at
