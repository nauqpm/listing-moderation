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
class CurrentDecision:
    """Current committed moderation decision projected from a single phase."""

    outcome: HumanOutcome | AutomatedOutcome
    reasons: list[dict[str, Any]]
    decided_at: datetime


def derive_current_decision(
    *,
    automated_outcome: AutomatedOutcome | None,
    automated_reasons: list[dict[str, Any]] | None,
    automated_decided_at: datetime | None,
    human_outcome: HumanOutcome | None,
    human_reasons: list[dict[str, Any]] | None,
    human_decided_at: datetime | None,
) -> CurrentDecision | None:
    """Derive outcome, reasons, and decided_at atomically from a single moderation phase.

    Precedence:
    1. Human moderation result when present.
    2. Otherwise, automated moderation result when present.
    3. Otherwise, None (listing has not been decided yet).
    """
    human_fields = (human_outcome, human_reasons, human_decided_at)
    if any(field is not None for field in human_fields):
        if human_outcome is None or human_reasons is None or human_decided_at is None:
            raise ValueError(
                "Incomplete human moderation decision: outcome, reasons, and decided_at "
                "must all be present together."
            )
        return CurrentDecision(
            outcome=human_outcome,
            reasons=human_reasons,
            decided_at=human_decided_at,
        )

    automated_fields = (automated_outcome, automated_reasons, automated_decided_at)
    if any(field is not None for field in automated_fields):
        if (
            automated_outcome is None
            or automated_reasons is None
            or automated_decided_at is None
        ):
            raise ValueError(
                "Incomplete automated moderation decision: outcome, reasons, and decided_at "
                "must all be present together."
            )
        return CurrentDecision(
            outcome=automated_outcome,
            reasons=automated_reasons,
            decided_at=automated_decided_at,
        )

    return None


@dataclass(frozen=True, slots=True)
class ListingView:
    """Minimal public read projection of a committed listing row.

    Excludes internal persistence columns (idempotency_key, submission_payload,
    normalized text, lifecycle timestamps, and retry metadata) while retaining
    both moderation phases for deterministic current-decision projection.
    """

    id: UUID
    seller_id: str
    category_id: str
    title: str
    description: str
    price_vnd: int
    status: ListingStatus
    created_at: datetime
    automated_outcome: AutomatedOutcome | None
    automated_reasons: list[dict[str, Any]] | None
    automated_decided_at: datetime | None
    human_outcome: HumanOutcome | None
    human_reasons: list[dict[str, Any]] | None
    human_decided_at: datetime | None

    @property
    def current_decision(self) -> CurrentDecision | None:
        """Derive current outcome, reasons, and decided_at from the active phase."""
        return derive_current_decision(
            automated_outcome=self.automated_outcome,
            automated_reasons=self.automated_reasons,
            automated_decided_at=self.automated_decided_at,
            human_outcome=self.human_outcome,
            human_reasons=self.human_reasons,
            human_decided_at=self.human_decided_at,
        )

    @property
    def current_outcome(self) -> HumanOutcome | AutomatedOutcome | None:
        """Derive current outcome from human result when present, else automated."""
        decision = self.current_decision
        return decision.outcome if decision is not None else None

    @property
    def current_reasons(self) -> list[dict[str, Any]] | None:
        """Derive current reasons from human result when present, else automated."""
        decision = self.current_decision
        return decision.reasons if decision is not None else None

    @property
    def current_decided_at(self) -> datetime | None:
        """Derive decided_at from human result when present, else automated."""
        decision = self.current_decision
        return decision.decided_at if decision is not None else None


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
    def current_decision(self) -> CurrentDecision | None:
        """Derive current outcome, reasons, and decided_at from the active phase."""
        return derive_current_decision(
            automated_outcome=self.automated_outcome,
            automated_reasons=self.automated_reasons,
            automated_decided_at=self.automated_decided_at,
            human_outcome=self.human_outcome,
            human_reasons=self.human_reasons,
            human_decided_at=self.human_decided_at,
        )

    @property
    def current_outcome(self) -> HumanOutcome | AutomatedOutcome | None:
        """Derive current outcome from human result when present, else automated."""
        decision = self.current_decision
        return decision.outcome if decision is not None else None

    @property
    def current_reasons(self) -> list[dict[str, Any]] | None:
        """Derive current reasons from human result when present, else automated."""
        decision = self.current_decision
        return decision.reasons if decision is not None else None

    @property
    def current_decided_at(self) -> datetime | None:
        """Derive decided_at from human result when present, else automated."""
        decision = self.current_decision
        return decision.decided_at if decision is not None else None
