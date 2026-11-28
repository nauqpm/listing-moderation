from datetime import datetime
from typing import Any, Literal

from pydantic import BaseModel, model_serializer

from listing_moderation.domain.listings import (
    AutomatedOutcome,
    HumanOutcome,
    ListingRecord,
    ListingStatus,
    ListingView,
)


class HealthStatusResponse(BaseModel):
    """Health probe payload matching openapi.yaml."""

    status: Literal["ok"] = "ok"


class HealthUnavailableResponse(BaseModel):
    """Failure payload returned with HTTP 503 when a probe fails."""

    status: Literal["not_ready"] = "not_ready"


class ErrorDetail(BaseModel):
    """Inner error object matching openapi.yaml#/components/schemas/Error."""

    code: str
    message: str


class ErrorResponse(BaseModel):
    """Uniform error envelope matching openapi.yaml#/components/schemas/Error."""

    error: ErrorDetail


class ReasonResponse(BaseModel):
    """Moderation reason matching openapi.yaml#/components/schemas/Reason."""

    rule_id: str
    message: str
    detail: dict[str, Any] | None = None

    @model_serializer(mode="plain")
    def _serialize(self) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "rule_id": self.rule_id,
            "message": self.message,
        }
        if self.detail is not None:
            payload["detail"] = self.detail
        return payload


class DecisionResponse(BaseModel):
    """Current phase decision matching openapi.yaml#/components/schemas/Decision."""

    outcome: AutomatedOutcome | HumanOutcome
    reasons: list[ReasonResponse]


class ListingAcceptedResponse(BaseModel):
    """Submission acknowledgement matching openapi.yaml#/components/schemas/ListingAccepted."""

    id: str
    status: ListingStatus

    @classmethod
    def from_record(cls, record: ListingRecord) -> "ListingAcceptedResponse":
        return cls(id=str(record.id), status=record.status)


class ListingResponse(BaseModel):
    """Public listing representation matching openapi.yaml#/components/schemas/Listing."""

    id: str
    seller_id: str
    title: str
    description: str
    price_vnd: int
    category_id: str
    status: ListingStatus
    created_at: datetime
    decided_at: datetime | None = None
    decision: DecisionResponse | None = None

    @classmethod
    def from_record(cls, record: ListingRecord | ListingView) -> "ListingResponse":
        current = record.current_decision
        decision: DecisionResponse | None = None
        decided_at: datetime | None = None
        if current is not None:
            reasons = [ReasonResponse.model_validate(reason) for reason in current.reasons]
            decision = DecisionResponse(
                outcome=current.outcome,
                reasons=reasons,
            )
            decided_at = current.decided_at
        return cls(
            id=str(record.id),
            seller_id=record.seller_id,
            title=record.title,
            description=record.description,
            price_vnd=record.price_vnd,
            category_id=record.category_id,
            status=record.status,
            created_at=record.created_at,
            decided_at=decided_at,
            decision=decision,
        )


class ListingCollectionResponse(BaseModel):
    """Listing list envelope matching GET /v1/listings 200 response in openapi.yaml."""

    items: list[ListingResponse]
