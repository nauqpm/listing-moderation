import logging
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import Connection, Engine, RowMapping, Text, bindparam, cast, func, insert, select
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import (
    DataError,
    DBAPIError,
    DisconnectionError,
    IntegrityError,
    InterfaceError,
    OperationalError,
    SQLAlchemyError,
)
from sqlalchemy.exc import TimeoutError as SQLAlchemyTimeoutError

from listing_moderation.adapters.outbound.postgres.schema import (
    categories_table,
    listings_table,
    sellers_table,
)
from listing_moderation.application.ports import (
    AcceptedListing,
    IdempotencyLookupResult,
)
from listing_moderation.application.submissions import (
    DatabaseInternalError,
    DatabaseUnavailableError,
    JsonbRepresentabilityError,
    SubmissionError,
    UnknownCategoryError,
    UnknownSellerError,
)
from listing_moderation.domain.listings import (
    AutomatedOutcome,
    HumanOutcome,
    ListingRecord,
    ListingStatus,
    normalize_duplicate_text,
)

logger = logging.getLogger(__name__)

# PostgreSQL SQLSTATE codes specifically representing invalid/unrepresentable JSONB input.
_JSONB_INPUT_SQLSTATES: frozenset[str] = frozenset(
    {
        "22P02",  # invalid_text_representation
        "22003",  # numeric_value_out_of_range
        "22021",  # character_not_in_repertoire
        "22023",  # invalid_parameter_value
        "22032",  # invalid_json_text
    }
)

# PostgreSQL SQLSTATE prefixes/codes indicating transient/infrastructure unavailability.
_TRANSIENT_SQLSTATE_PREFIXES: tuple[str, ...] = ("08", "53", "57")
_TRANSIENT_SQLSTATES: frozenset[str] = frozenset(
    {
        "25P03",  # idle_in_transaction_session_timeout
        "40001",  # serialization_failure
        "40003",  # statement_completion_unknown
        "40P01",  # deadlock_detected
        "55P03",  # lock_not_available (lock_timeout / NOWAIT)
    }
)
_FK_VIOLATION_SQLSTATE = "23503"


def _extract_pg_sqlstate(exc: BaseException) -> str | None:
    orig = getattr(exc, "orig", exc)
    sqlstate = getattr(orig, "sqlstate", None)
    if isinstance(sqlstate, str):
        return sqlstate
    pgcode = getattr(orig, "pgcode", None)
    if isinstance(pgcode, str):
        return pgcode
    return None


def _extract_pg_constraint_name(exc: BaseException) -> str | None:
    orig = getattr(exc, "orig", exc)
    diag = getattr(orig, "diag", None)
    constraint_name = getattr(diag, "constraint_name", None)
    if isinstance(constraint_name, str):
        return constraint_name
    return None


def is_transient_database_error(exc: BaseException) -> bool:
    """Return True when an exception indicates DB unavailability or a retryable infra failure."""
    if isinstance(
        exc,
        (
            OperationalError,
            InterfaceError,
            DisconnectionError,
            SQLAlchemyTimeoutError,
            OSError,
            TimeoutError,
        ),
    ):
        return True
    if isinstance(exc, DBAPIError):
        if exc.connection_invalidated:
            return True
        sqlstate = _extract_pg_sqlstate(exc)
        if sqlstate is not None and (
            sqlstate in _TRANSIENT_SQLSTATES
            or sqlstate.startswith(_TRANSIENT_SQLSTATE_PREFIXES)
        ):
            return True
    return False


def is_jsonb_representability_error(exc: BaseException) -> bool:
    """Return True only for recognized PostgreSQL input-related JSONB conversion errors."""
    if not isinstance(exc, DataError):
        return False
    sqlstate = _extract_pg_sqlstate(exc)
    return sqlstate in _JSONB_INPUT_SQLSTATES


def validate_jsonb_object_representability(conn: Connection, raw_json: str) -> None:
    """Validate that raw_json casts to a PostgreSQL JSONB object without decoding back to Python."""
    stmt = select(func.jsonb_typeof(cast(bindparam("raw_json", raw_json, type_=Text), JSONB)))
    try:
        jsonb_type = conn.execute(stmt).scalar_one()
    except Exception as exc:
        if is_jsonb_representability_error(exc):
            raise JsonbRepresentabilityError() from None
        if is_transient_database_error(exc):
            logger.warning(
                "Transient database error during JSONB validation: type=%s sqlstate=%s",
                type(exc).__name__,
                _extract_pg_sqlstate(exc),
            )
            raise DatabaseUnavailableError() from None
        raise
    if jsonb_type != "object":
        raise JsonbRepresentabilityError()


def find_idempotency_match(
    conn: Connection,
    *,
    idempotency_key: str,
    raw_json: str,
) -> IdempotencyLookupResult | None:
    """Look up a committed idempotency key and compare payloads inside PostgreSQL."""
    payload_param = cast(bindparam("raw_json", raw_json, type_=Text), JSONB)
    stmt = select(
        listings_table.c.id,
        listings_table.c.status,
        (listings_table.c.submission_payload == payload_param).label("payload_matches"),
    ).where(listings_table.c.idempotency_key == idempotency_key)

    row = conn.execute(stmt).mappings().one_or_none()
    if row is None:
        return None
    return IdempotencyLookupResult(
        listing_id=row["id"],
        status=ListingStatus(row["status"]),
        payload_matches=bool(row["payload_matches"]),
    )


def seller_exists(conn: Connection, seller_id: str) -> bool:
    """Check whether seller_id exists in sellers without acquiring row locks."""
    stmt = select(sellers_table.c.id).where(sellers_table.c.id == seller_id)
    return conn.execute(stmt).scalar_one_or_none() is not None


def category_exists(conn: Connection, category_id: str) -> bool:
    """Check whether category_id exists in categories without acquiring row locks."""
    stmt = select(categories_table.c.id).where(categories_table.c.id == category_id)
    return conn.execute(stmt).scalar_one_or_none() is not None


def try_insert_pending_listing(
    conn: Connection,
    *,
    listing_id: UUID,
    seller_id: str,
    category_id: str,
    title: str,
    description: str,
    price_vnd: int,
    idempotency_key: str | None = None,
    raw_json: str | None = None,
) -> AcceptedListing | None:
    """Insert a pending listing on a caller-owned connection without committing.

    For keyed submissions, casts the original validated JSON text directly to JSONB
    and uses ON CONFLICT (idempotency_key) DO NOTHING RETURNING id, status.
    """
    if (idempotency_key is None) != (raw_json is None):
        raise ValueError("idempotency_key and raw_json must either both be set or both be None")

    values: dict[str, Any] = {
        "id": listing_id,
        "seller_id": seller_id,
        "category_id": category_id,
        "title": title,
        "description": description,
        "price_vnd": price_vnd,
        "status": ListingStatus.PENDING.value,
        "idempotency_key": idempotency_key,
        "submission_payload": (
            cast(bindparam("raw_json", raw_json, type_=Text), JSONB)
            if raw_json is not None
            else None
        ),
        "normalized_title": normalize_duplicate_text(title),
        "normalized_description": normalize_duplicate_text(description),
    }

    stmt = pg_insert(listings_table).values(**values)
    if idempotency_key is not None:
        stmt = stmt.on_conflict_do_nothing(index_elements=[listings_table.c.idempotency_key])
    stmt = stmt.returning(listings_table.c.id, listings_table.c.status)

    try:
        row = conn.execute(stmt).mappings().one_or_none()
    except IntegrityError as exc:
        if _extract_pg_sqlstate(exc) == _FK_VIOLATION_SQLSTATE:
            constraint = _extract_pg_constraint_name(exc)
            if constraint == "fk_listings_seller_id":
                raise UnknownSellerError() from None
            if constraint == "fk_listings_category_id":
                raise UnknownCategoryError() from None
        raise

    if row is None:
        return None
    return AcceptedListing(id=row["id"], status=ListingStatus(row["status"]))


class PostgresListingSubmissionTransaction:
    """Adapter binding submission repository queries to a single caller-owned connection."""

    def __init__(self, conn: Connection) -> None:
        self._conn = conn

    def validate_jsonb_representability(self, raw_json: str) -> None:
        validate_jsonb_object_representability(self._conn, raw_json)

    def find_idempotency_match(
        self,
        *,
        idempotency_key: str,
        raw_json: str,
    ) -> IdempotencyLookupResult | None:
        return find_idempotency_match(
            self._conn,
            idempotency_key=idempotency_key,
            raw_json=raw_json,
        )

    def seller_exists(self, seller_id: str) -> bool:
        return seller_exists(self._conn, seller_id)

    def category_exists(self, category_id: str) -> bool:
        return category_exists(self._conn, category_id)

    def try_insert_pending_listing(
        self,
        *,
        listing_id: UUID,
        seller_id: str,
        category_id: str,
        title: str,
        description: str,
        price_vnd: int,
        idempotency_key: str | None,
        raw_json: str | None,
    ) -> AcceptedListing | None:
        return try_insert_pending_listing(
            self._conn,
            listing_id=listing_id,
            seller_id=seller_id,
            category_id=category_id,
            title=title,
            description=description,
            price_vnd=price_vnd,
            idempotency_key=idempotency_key,
            raw_json=raw_json,
        )


class PostgresListingSubmissionUnitOfWork:
    """Opens READ COMMITTED transactions and classifies transient DB infrastructure errors."""

    def __init__(self, engine: Engine) -> None:
        self._engine = engine

    @contextmanager
    def transaction(self) -> Iterator[PostgresListingSubmissionTransaction]:
        try:
            with self._engine.connect() as conn, conn.begin():
                yield PostgresListingSubmissionTransaction(conn)
        except SubmissionError:
            raise
        except Exception as exc:
            if is_transient_database_error(exc):
                logger.warning(
                    "Transient database error during submission: type=%s sqlstate=%s",
                    type(exc).__name__,
                    _extract_pg_sqlstate(exc),
                )
                raise DatabaseUnavailableError() from None
            if isinstance(exc, SQLAlchemyError):
                logger.error(
                    "Unexpected database error during submission: type=%s sqlstate=%s",
                    type(exc).__name__,
                    _extract_pg_sqlstate(exc),
                )
                raise DatabaseInternalError() from None
            raise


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
