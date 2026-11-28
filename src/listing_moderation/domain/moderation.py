from __future__ import annotations

import copy
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any
from uuid import UUID

from listing_moderation.domain.keyword_matching import find_banned_keyword_matches
from listing_moderation.domain.listings import (
    ACTIVE_LISTING_STATUSES,
    AutomatedOutcome,
    DuplicateIdentity,
    HumanOutcome,
    ListingStatus,
)
from listing_moderation.domain.reference_data import BannedKeyword, Category, Seller

PRICE_VND_MIN = 0
PRICE_VND_MAX = 9_223_372_036_854_775_807
TRUSTED_SELLER_THRESHOLD = 80
BYPASSED_TRUSTED_RULES: tuple[str, str] = ("R2", "R5")


class ModerationFactError(ValueError):
    """Raised when required moderation inputs or reference facts are missing or invalid."""


class DuplicateCheckUnavailableError(ModerationFactError):
    """Raised when R3 is evaluated without a confirmed duplicate-check result."""


def _require_nonnegative_int64(value: Any, label: str) -> int:
    if (
        isinstance(value, bool)
        or not isinstance(value, int)
        or not (PRICE_VND_MIN <= value <= PRICE_VND_MAX)
    ):
        raise ModerationFactError(
            f"{label} must be an integer between {PRICE_VND_MIN} and {PRICE_VND_MAX}."
        )
    return value


@dataclass(frozen=True, slots=True)
class ModerationListingInput:
    """Explicit listing facts supplied to deterministic moderation rules."""

    id: UUID
    seller_id: str
    category_id: str
    title: str
    description: str
    price_vnd: int

    def __post_init__(self) -> None:
        if not self.seller_id.strip() or not self.category_id.strip():
            raise ModerationFactError("listing seller_id and category_id must not be blank.")
        _require_nonnegative_int64(self.price_vnd, "listing.price_vnd")

    @property
    def duplicate_identity(self) -> DuplicateIdentity:
        return DuplicateIdentity.from_listing_content(
            seller_id=self.seller_id,
            category_id=self.category_id,
            price_vnd=self.price_vnd,
            title=self.title,
            description=self.description,
        )


@dataclass(frozen=True, slots=True)
class ActiveDuplicateCandidate:
    """Existing listing snapshot inspected by R3 for active-duplicate matching."""

    listing_id: UUID
    status: ListingStatus
    identity: DuplicateIdentity


@dataclass(frozen=True, slots=True)
class DuplicateCheckResult:
    """Explicit R3 lookup result distinguishing confirmed absence from unavailability."""

    checked: bool
    candidates: tuple[ActiveDuplicateCandidate, ...] = ()

    def __post_init__(self) -> None:
        if not self.checked and self.candidates:
            raise ModerationFactError("Unavailable duplicate check cannot contain candidates.")

    @classmethod
    def completed(cls, candidates: Sequence[ActiveDuplicateCandidate] = ()) -> DuplicateCheckResult:
        return cls(checked=True, candidates=tuple(candidates))

    @classmethod
    def no_match(cls) -> DuplicateCheckResult:
        return cls(checked=True)

    @classmethod
    def unavailable(cls) -> DuplicateCheckResult:
        return cls(checked=False)


@dataclass(frozen=True, slots=True)
class ModerationReason:
    """Structured explanation for a single moderation rule that fired."""

    rule_id: str
    message: str
    detail: dict[str, Any] | None = None

    def to_dict(self) -> dict[str, Any]:
        payload: dict[str, Any] = {"rule_id": self.rule_id, "message": self.message}
        if self.detail is not None:
            payload["detail"] = copy.deepcopy(self.detail)
        return payload


@dataclass(frozen=True, slots=True)
class AutomatedModerationResult:
    """Deterministic automated moderation outcome and fired reasons."""

    outcome: AutomatedOutcome
    reasons: tuple[ModerationReason, ...]

    def __post_init__(self) -> None:
        rule_ids = tuple(reason.rule_id for reason in self.reasons)
        allowed = {
            AutomatedOutcome.APPROVED: {("R4",), ("DEFAULT",)},
            AutomatedOutcome.ESCALATED: {("R2",), ("R5",), ("R2", "R5")},
        }
        if self.outcome is AutomatedOutcome.REJECTED:
            is_valid = bool(rule_ids) and (all(r == "R1" for r in rule_ids) or rule_ids == ("R3",))
        else:
            is_valid = rule_ids in allowed.get(self.outcome, set())
        if not is_valid:
            raise ModerationFactError(
                f"Inconsistent moderation result: {self.outcome.value!r} with {rule_ids!r}."
            )

    def reasons_as_dicts(self) -> list[dict[str, Any]]:
        return [reason.to_dict() for reason in self.reasons]


def _require_matching_seller(listing: ModerationListingInput, seller: Seller) -> Seller:
    if not isinstance(seller, Seller) or seller.id != listing.seller_id:
        raise ModerationFactError(f"Missing or mismatched seller for '{listing.seller_id}'.")
    return seller


def evaluate_r1_banned_keywords(
    listing: ModerationListingInput, banned_keywords: Sequence[BannedKeyword]
) -> tuple[ModerationReason, ...]:
    """Evaluate R1 banned-keyword detection independently on title and description."""
    try:
        matches = find_banned_keyword_matches(
            title=listing.title,
            description=listing.description,
            banned_keywords=banned_keywords,
        )
    except ValueError as exc:
        raise ModerationFactError(str(exc)) from exc

    prefixes = {("title",): "Title contains", ("description",): "Description contains"}
    return tuple(
        ModerationReason(
            rule_id="R1",
            message=(
                f'{prefixes.get(match.matched_fields, "Title and description contain")} '
                f'banned keyword "{match.keyword}"'
            ),
            detail={
                "keyword": match.keyword,
                "matched_fields": list(match.matched_fields),
                "match_methods": list(match.match_methods),
            },
        )
        for match in matches
    )


def evaluate_r2_price_anomaly(
    listing: ModerationListingInput, category: Category
) -> ModerationReason | None:
    """Evaluate R2 price anomaly using exact integer inequalities (strict bounds)."""
    if not isinstance(category, Category) or category.id != listing.category_id:
        raise ModerationFactError(f"Missing or mismatched category for '{listing.category_id}'.")
    median = _require_nonnegative_int64(category.median_price_vnd, "category.median_price_vnd")
    price = listing.price_vnd

    if price > 3 * median:
        direction = "above_upper_bound"
        relation = "exceeds 3x"
    elif 3 * price < median:
        direction = "below_lower_bound"
        relation = "is below one-third of"
    else:
        return None

    return ModerationReason(
        rule_id="R2",
        message=(
            f"Listing price {price} VND {relation} category '{category.id}' "
            f"median price {median} VND"
        ),
        detail={
            "category_id": category.id,
            "price_vnd": price,
            "median_price_vnd": median,
            "direction": direction,
        },
    )


def evaluate_r3_duplicate(
    listing: ModerationListingInput, duplicate_check: DuplicateCheckResult
) -> ModerationReason | None:
    """Evaluate R3 active duplicate detection from an explicit caller-supplied check result."""
    if not isinstance(duplicate_check, DuplicateCheckResult) or not duplicate_check.checked:
        raise DuplicateCheckUnavailableError(
            "Active duplicate check is unavailable and cannot be treated as clean."
        )

    target = listing.duplicate_identity
    matches = sorted(
        (
            c
            for c in duplicate_check.candidates
            if c.listing_id != listing.id
            and c.status in ACTIVE_LISTING_STATUSES
            and c.identity == target
        ),
        key=lambda c: str(c.listing_id),
    )
    if not matches:
        return None

    matched = matches[0]
    return ModerationReason(
        rule_id="R3",
        message=(
            f"Listing duplicates active listing '{matched.listing_id}' "
            f"with status '{matched.status.value}'"
        ),
        detail={
            "duplicate_listing_id": str(matched.listing_id),
            "duplicate_status": matched.status.value,
        },
    )


def evaluate_r4_trusted_seller(
    listing: ModerationListingInput, seller: Seller
) -> ModerationReason | None:
    """Evaluate R4 trusted seller fast-track (trust_score >= 80)."""
    verified_seller = _require_matching_seller(listing, seller)
    if verified_seller.trust_score < TRUSTED_SELLER_THRESHOLD:
        return None
    return ModerationReason(
        rule_id="R4",
        message=(
            f"Seller '{verified_seller.id}' qualifies for trusted fast-track approval "
            f"(trust_score {verified_seller.trust_score} >= {TRUSTED_SELLER_THRESHOLD})"
        ),
        detail={
            "seller_id": verified_seller.id,
            "trust_score": verified_seller.trust_score,
            "threshold": TRUSTED_SELLER_THRESHOLD,
            "bypassed_rules": list(BYPASSED_TRUSTED_RULES),
        },
    )


def evaluate_r5_unverified_seller(
    listing: ModerationListingInput, seller: Seller
) -> ModerationReason | None:
    """Evaluate R5 unverified seller escalation (verified == False)."""
    verified_seller = _require_matching_seller(listing, seller)
    if verified_seller.verified:
        return None
    return ModerationReason(
        rule_id="R5",
        message=f"Seller '{verified_seller.id}' is unverified and requires human review",
        detail={"seller_id": verified_seller.id, "verified": False},
    )


def evaluate_pre_duplicate_moderation(
    *, listing: ModerationListingInput, banned_keywords: Sequence[BannedKeyword]
) -> AutomatedModerationResult | None:
    """Stage 1: evaluate mandatory R1 before acquiring seller locks or running R3 lookup."""
    r1_reasons = evaluate_r1_banned_keywords(listing, banned_keywords)
    if r1_reasons:
        return AutomatedModerationResult(outcome=AutomatedOutcome.REJECTED, reasons=r1_reasons)
    return None


def evaluate_post_r1_moderation(
    *,
    listing: ModerationListingInput,
    seller: Seller,
    category: Category,
    duplicate_check: DuplicateCheckResult,
) -> AutomatedModerationResult:
    """Stage 2: evaluate R3 -> R4 -> (R2 + R5) -> DEFAULT after R1 has cleared."""
    r3_reason = evaluate_r3_duplicate(listing, duplicate_check)
    if r3_reason is not None:
        return AutomatedModerationResult(outcome=AutomatedOutcome.REJECTED, reasons=(r3_reason,))

    r4_reason = evaluate_r4_trusted_seller(listing, seller)
    if r4_reason is not None:
        return AutomatedModerationResult(outcome=AutomatedOutcome.APPROVED, reasons=(r4_reason,))

    escalations = tuple(
        reason
        for reason in (
            evaluate_r2_price_anomaly(listing, category),
            evaluate_r5_unverified_seller(listing, seller),
        )
        if reason is not None
    )
    if escalations:
        return AutomatedModerationResult(outcome=AutomatedOutcome.ESCALATED, reasons=escalations)

    return AutomatedModerationResult(
        outcome=AutomatedOutcome.APPROVED,
        reasons=(
            ModerationReason(
                rule_id="DEFAULT",
                message="No applicable rejection or escalation rule was triggered.",
            ),
        ),
    )


def evaluate_automated_moderation(
    *,
    listing: ModerationListingInput,
    seller: Seller,
    category: Category,
    banned_keywords: Sequence[BannedKeyword],
    duplicate_check: DuplicateCheckResult | Callable[[DuplicateIdentity], DuplicateCheckResult],
) -> AutomatedModerationResult:
    """Evaluate full automated moderation: R1 -> R3 -> R4 -> (R2 + R5) -> DEFAULT."""
    r1_result = evaluate_pre_duplicate_moderation(listing=listing, banned_keywords=banned_keywords)
    if r1_result is not None:
        return r1_result

    resolved = (
        duplicate_check(listing.duplicate_identity)
        if callable(duplicate_check)
        else duplicate_check
    )
    return evaluate_post_r1_moderation(
        listing=listing, seller=seller, category=category, duplicate_check=resolved
    )


def build_human_decision_reason(
    *,
    outcome: HumanOutcome,
    moderator_id: str,
    note: str | None = None,
) -> ModerationReason:
    """Build the deterministic HUMAN reason preserving omitted vs empty note semantics."""
    if not isinstance(outcome, HumanOutcome):
        raise ModerationFactError("Human decision outcome must be a valid HumanOutcome.")
    if not isinstance(moderator_id, str):
        raise ModerationFactError("moderator_id must be a string.")
    if note is not None and not isinstance(note, str):
        raise ModerationFactError("note must be a string when provided.")

    detail: dict[str, Any] = {"moderator_id": moderator_id}
    if note is not None:
        detail["note"] = note

    message = (
        "Approved by human moderator."
        if outcome is HumanOutcome.APPROVED
        else "Rejected by human moderator."
    )
    return ModerationReason(rule_id="HUMAN", message=message, detail=detail)
