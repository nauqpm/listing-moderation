from collections.abc import Mapping
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import Connection, RowMapping, insert, select

from listing_moderation.adapters.outbound.postgres.schema import listings_table
from listing_moderation.domain.listings import (
    AutomatedOutcome,
    HumanOutcome,
    ListingRecord,
    ListingStatus,
    normalize_duplicate_text,
)


def row_to_listing_record(row: RowMapping | Mapping[str, Any]) -> ListingRecord:
    """Map a PostgreSQL listings row to a domain ListingRecord snapshot."""
    return ListingRecord(
        id=row["id"],
        seller_id=row["seller_id"],
        category_id=row["category_id"],
        title=row["title"],
        description=row["description"],
        price_vnd=row["price_vnd"],
        status=ListingStatus(row["status"]),
        created_at=row["created_at"],
        idempotency_key=row["idempotency_key"],
        submission_payload=row["submission_payload"],
        normalized_title=row["normalized_title"],
        normalized_description=row["normalized_description"],
        automated_outcome=(
            AutomatedOutcome(row["automated_outcome"])
            if row["automated_outcome"] is not None
            else None
        ),
        automated_reasons=row["automated_reasons"],
        automated_decided_at=row["automated_decided_at"],
        human_outcome=(
            HumanOutcome(row["human_outcome"]) if row["human_outcome"] is not None else None
        ),
        human_reasons=row["human_reasons"],
        human_decided_at=row["human_decided_at"],
        published_at=row["published_at"],
        expired_at=row["expired_at"],
        failure_count=row["failure_count"],
        next_attempt_at=row["next_attempt_at"],
        last_error_code=row["last_error_code"],
        last_failed_at=row["last_failed_at"],
        processing_blocked_at=row["processing_blocked_at"],
        retry_generation=row["retry_generation"],
    )


def insert_listing(
    conn: Connection,
    *,
    listing_id: UUID,
    seller_id: str,
    category_id: str,
    title: str,
    description: str,
    price_vnd: int,
    idempotency_key: str | None = None,
    submission_payload: dict[str, Any] | None = None,
    status: ListingStatus | str = ListingStatus.PENDING,
    created_at: datetime | None = None,
    automated_outcome: AutomatedOutcome | str | None = None,
    automated_reasons: list[dict[str, Any]] | None = None,
    automated_decided_at: datetime | None = None,
    human_outcome: HumanOutcome | str | None = None,
    human_reasons: list[dict[str, Any]] | None = None,
    human_decided_at: datetime | None = None,
    published_at: datetime | None = None,
    expired_at: datetime | None = None,
    failure_count: int = 0,
    next_attempt_at: datetime | None = None,
    last_error_code: str | None = None,
    last_failed_at: datetime | None = None,
    processing_blocked_at: datetime | None = None,
    retry_generation: int = 0,
) -> ListingRecord:
    """Insert a listing row on a caller-owned connection without committing."""
    values: dict[str, Any] = {
        "id": listing_id,
        "seller_id": seller_id,
        "category_id": category_id,
        "title": title,
        "description": description,
        "price_vnd": price_vnd,
        "status": str(status),
        "idempotency_key": idempotency_key,
        "submission_payload": submission_payload,
        "normalized_title": normalize_duplicate_text(title),
        "normalized_description": normalize_duplicate_text(description),
        "automated_outcome": str(automated_outcome) if automated_outcome is not None else None,
        "automated_reasons": automated_reasons,
        "automated_decided_at": automated_decided_at,
        "human_outcome": str(human_outcome) if human_outcome is not None else None,
        "human_reasons": human_reasons,
        "human_decided_at": human_decided_at,
        "published_at": published_at,
        "expired_at": expired_at,
        "failure_count": failure_count,
        "next_attempt_at": next_attempt_at,
        "last_error_code": last_error_code,
        "last_failed_at": last_failed_at,
        "processing_blocked_at": processing_blocked_at,
        "retry_generation": retry_generation,
    }
    if created_at is not None:
        values["created_at"] = created_at

    stmt = insert(listings_table).values(**values).returning(listings_table)
    row = conn.execute(stmt).mappings().one()
    return row_to_listing_record(row)


def get_listing_by_id(conn: Connection, listing_id: UUID) -> ListingRecord | None:
    """Fetch a single listing row by primary key on a caller-owned connection."""
    row = (
        conn.execute(select(listings_table).where(listings_table.c.id == listing_id))
        .mappings()
        .one_or_none()
    )
    if row is None:
        return None
    return row_to_listing_record(row)
