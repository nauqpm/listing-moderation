from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.config import Config
from alembic.migration import MigrationContext
from sqlalchemy import (
    CheckConstraint,
    Engine,
    func,
    insert,
    inspect,
    select,
    text,
)
from sqlalchemy.exc import DataError, IntegrityError

from listing_moderation.adapters.inbound.cli.bootstrap import run_bootstrap
from listing_moderation.adapters.outbound.filesystem.seed_loader import FilesystemSeedLoader
from listing_moderation.adapters.outbound.postgres.listings import (
    get_listing_by_id,
    insert_listing,
)
from listing_moderation.adapters.outbound.postgres.migrations import run_migrations
from listing_moderation.adapters.outbound.postgres.repositories import PostgresReferenceDataStore
from listing_moderation.adapters.outbound.postgres.schema import (
    banned_keywords_table,
    bootstrap_state_table,
    categories_table,
    listings_table,
    metadata,
    sellers_table,
)
from listing_moderation.config import Settings
from listing_moderation.domain.listings import (
    AutomatedOutcome,
    HumanOutcome,
    ListingStatus,
    normalize_duplicate_text,
)

pytestmark = pytest.mark.integration

_INITIAL_REVISION = "20260101_0001"
_LISTINGS_REVISION = "20260101_0002"
_INT64_MAX = 9_223_372_036_854_775_807
_INT64_OVERFLOW = _INT64_MAX + 1

_T0 = datetime(2026, 1, 1, 10, 0, 0, tzinfo=UTC)
_T1 = datetime(2026, 1, 1, 10, 1, 0, tzinfo=UTC)
_T2 = datetime(2026, 1, 1, 10, 2, 0, tzinfo=UTC)
_T3 = datetime(2026, 1, 1, 10, 3, 0, tzinfo=UTC)
_T4 = datetime(2026, 1, 1, 10, 4, 0, tzinfo=UTC)

_AUTO_APPROVED_REASONS = [{"rule_id": "DEFAULT", "message": "All automated checks passed"}]
_AUTO_REJECTED_REASONS = [{"rule_id": "R1", "message": 'title contains banned term "replica"'}]
_AUTO_ESCALATED_REASONS = [{"rule_id": "R5", "message": "Seller is not verified"}]
_HUMAN_APPROVED_REASONS = [
    {
        "rule_id": "HUMAN",
        "message": "Approved after manual verification",
        "detail": {"moderator_id": "mod-42", "note": "invoice checked"},
    }
]
_HUMAN_REJECTED_REASONS = [
    {
        "rule_id": "HUMAN",
        "message": "Rejected after manual review",
        "detail": {"moderator_id": "mod-42", "note": "suspicious photos"},
    }
]


def _alembic_config(database_url: str, alembic_ini_path: Path) -> Config:
    cfg = Config(str(alembic_ini_path))
    cfg.attributes["database_url"] = database_url
    cfg.attributes["configure_logger"] = False
    cfg.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))
    return cfg


def _bootstrap_db(
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = Settings(
        database_url=database_url,
        seed_dir=seed_dir,
        alembic_ini_path=alembic_ini_path,
        db_connect_timeout_seconds=3,
        readiness_statement_timeout_ms=2000,
    )
    run_bootstrap(settings)


def _base_listing_values(**overrides: Any) -> dict[str, Any]:
    title = overrides.get("title", "iPhone 15 Pro 256GB")
    description = overrides.get("description", "Good condition, original box")
    values: dict[str, Any] = {
        "id": uuid4(),
        "seller_id": "s-1001",
        "category_id": "c-phones",
        "title": title,
        "description": description,
        "price_vnd": 6_000_000,
        "status": "pending",
        "idempotency_key": None,
        "submission_payload": None,
        "normalized_title": normalize_duplicate_text(title),
        "normalized_description": normalize_duplicate_text(description),
        "automated_outcome": None,
        "automated_reasons": None,
        "automated_decided_at": None,
        "human_outcome": None,
        "human_reasons": None,
        "human_decided_at": None,
        "published_at": None,
        "expired_at": None,
        "failure_count": 0,
        "next_attempt_at": None,
        "last_error_code": None,
        "last_failed_at": None,
        "processing_blocked_at": None,
        "retry_generation": 0,
    }
    values.update(overrides)
    return values


# ---------------------------------------------------------------------------
# 1. Migration upgrade, data preservation, downgrade, and re-upgrade
# ---------------------------------------------------------------------------


def test_clean_upgrade_to_head_creates_26_column_listings_table(
    clean_db_engine: Engine,
    database_url: str,
    alembic_ini_path: Path,
) -> None:
    run_migrations(database_url, alembic_ini_path)

    with clean_db_engine.connect() as conn:
        version = conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
        columns = conn.execute(
            text(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = 'listings' "
                "ORDER BY ordinal_position"
            )
        ).scalars().all()

    assert version == _LISTINGS_REVISION
    assert len(columns) == 26
    assert columns == [col.name for col in listings_table.columns]


def test_upgrade_from_reference_revision_preserves_reference_and_custom_data(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    cfg = _alembic_config(database_url, alembic_ini_path)
    command.upgrade(cfg, _INITIAL_REVISION)

    dataset = FilesystemSeedLoader(seed_dir).load()
    PostgresReferenceDataStore(clean_db_engine).upsert_reference_data(dataset)

    with clean_db_engine.begin() as conn:
        conn.execute(
            insert(sellers_table).values(
                id="s-custom-pre-m12",
                name="Pre-M1.2 Seller",
                trust_score=65,
                verified=True,
                note="preserved",
            )
        )
        conn.execute(
            insert(categories_table).values(
                id="c-custom-pre-m12",
                name="Pre-M1.2 Category",
                median_price_vnd=2_500_000,
            )
        )
        conn.execute(
            insert(banned_keywords_table).values(
                normalized_term="pre-m12 term",
                term="pre-m12 term",
            )
        )

    # Upgrade to head from the populated 20260101_0001 revision.
    command.upgrade(cfg, "head")

    with clean_db_engine.connect() as conn:
        version = conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
        seller_ids = set(conn.execute(select(sellers_table.c.id)).scalars().all())
        category_ids = set(conn.execute(select(categories_table.c.id)).scalars().all())
        keyword_terms = set(conn.execute(select(banned_keywords_table.c.term)).scalars().all())
        state_row = conn.execute(select(bootstrap_state_table)).mappings().one()

    assert version == _LISTINGS_REVISION
    assert "s-custom-pre-m12" in seller_ids
    assert len(seller_ids) == 9
    assert "c-custom-pre-m12" in category_ids
    assert len(category_ids) == 6
    assert "pre-m12 term" in keyword_terms
    assert len(keyword_terms) == 7
    assert state_row["status"] == "ready"
    assert state_row["seed_checksum"] == dataset.checksum


def test_downgrade_and_reupgrade_listings_revision(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap_db(database_url, seed_dir, alembic_ini_path)
    cfg = _alembic_config(database_url, alembic_ini_path)

    with clean_db_engine.begin() as conn:
        insert_listing(
            conn,
            listing_id=uuid4(),
            seller_id="s-1001",
            category_id="c-phones",
            title="Downgrade Test Listing",
            description="Inserted before downgrade",
            price_vnd=5_000_000,
        )

    command.downgrade(cfg, _INITIAL_REVISION)

    inspector = inspect(clean_db_engine)
    assert "listings" not in inspector.get_table_names(schema="public")
    with clean_db_engine.connect() as conn:
        version = conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
        sellers_count = conn.execute(select(func.count()).select_from(sellers_table)).scalar_one()
        state_status = conn.execute(select(bootstrap_state_table.c.status)).scalar_one()
    assert version == _INITIAL_REVISION
    assert sellers_count == 8
    assert state_status == "ready"

    # Re-upgrade back to head and verify listings table works again.
    command.upgrade(cfg, "head")
    inspector = inspect(clean_db_engine)
    assert "listings" in inspector.get_table_names(schema="public")

    new_id = uuid4()
    with clean_db_engine.begin() as conn:
        created = insert_listing(
            conn,
            listing_id=new_id,
            seller_id="s-1001",
            category_id="c-phones",
            title="Post Re-upgrade Listing",
            description="",
            price_vnd=6_000_000,
        )
    assert created.id == new_id
    assert created.status == ListingStatus.PENDING


# ---------------------------------------------------------------------------
# 2. Agreement between Alembic migration and SQLAlchemy Core metadata
# ---------------------------------------------------------------------------


def test_alembic_schema_agrees_with_sqlalchemy_metadata(
    clean_db_engine: Engine,
    database_url: str,
    alembic_ini_path: Path,
) -> None:
    run_migrations(database_url, alembic_ini_path)

    inspector = inspect(clean_db_engine)

    # Columns: names, nullability, types, collations, defaults
    db_columns = {col["name"]: col for col in inspector.get_columns("listings")}
    sa_columns = {col.name: col for col in listings_table.columns}
    assert list(db_columns.keys()) == [col.name for col in listings_table.columns]
    assert len(db_columns) == 26

    for name, sa_col in sa_columns.items():
        db_col = db_columns[name]
        assert db_col["nullable"] == sa_col.nullable, f"Nullability mismatch on {name}"

    with clean_db_engine.connect() as conn:
        col_meta_rows = conn.execute(
            text(
                "SELECT column_name, data_type, character_maximum_length, collation_name "
                "FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = 'listings'"
            )
        ).mappings().all()
        col_meta = {row["column_name"]: row for row in col_meta_rows}

        check_names = set(
            conn.execute(
                text(
                    "SELECT conname FROM pg_constraint "
                    "WHERE conrelid = 'public.listings'::regclass AND contype = 'c'"
                )
            ).scalars().all()
        )
        pg_index_defs = dict(
            conn.execute(
                text(
                    "SELECT indexname, indexdef FROM pg_indexes "
                    "WHERE schemaname = 'public' AND tablename = 'listings'"
                )
            ).all()
        )

        # Autogenerate comparison verifies Alembic sees zero drift on tables/columns/FKs/UQ/indexes.
        mc = MigrationContext.configure(
            conn,
            opts={"compare_type": True, "compare_server_default": True},
        )
        diffs = compare_metadata(mc, metadata)

    assert col_meta["id"]["data_type"] == "uuid"
    assert col_meta["price_vnd"]["data_type"] == "bigint"
    assert col_meta["retry_generation"]["data_type"] == "bigint"
    assert col_meta["failure_count"]["data_type"] == "integer"
    assert col_meta["idempotency_key"]["data_type"] == "character varying"
    assert col_meta["idempotency_key"]["character_maximum_length"] == 128
    assert col_meta["submission_payload"]["data_type"] == "jsonb"
    assert col_meta["automated_reasons"]["data_type"] == "jsonb"
    assert col_meta["human_reasons"]["data_type"] == "jsonb"

    # Explicit C collation on stored identity text and idempotency key;
    # default collation on FK columns to match sellers.id and categories.id.
    assert col_meta["idempotency_key"]["collation_name"] == "C"
    assert col_meta["normalized_title"]["collation_name"] == "C"
    assert col_meta["normalized_description"]["collation_name"] == "C"
    assert col_meta["seller_id"]["collation_name"] is None
    assert col_meta["category_id"]["collation_name"] is None

    # Primary key
    pk = inspector.get_pk_constraint("listings")
    assert pk["name"] == "pk_listings"
    assert pk["constrained_columns"] == ["id"]

    # Foreign keys with RESTRICT
    fks = {fk["name"]: fk for fk in inspector.get_foreign_keys("listings")}
    assert set(fks.keys()) == {"fk_listings_seller_id", "fk_listings_category_id"}
    assert fks["fk_listings_seller_id"]["referred_table"] == "sellers"
    assert fks["fk_listings_seller_id"]["referred_columns"] == ["id"]
    assert fks["fk_listings_seller_id"]["options"].get("ondelete") == "RESTRICT"
    assert fks["fk_listings_category_id"]["referred_table"] == "categories"
    assert fks["fk_listings_category_id"]["referred_columns"] == ["id"]
    assert fks["fk_listings_category_id"]["options"].get("ondelete") == "RESTRICT"

    # Unique constraint
    uqs = {uq["name"]: uq for uq in inspector.get_unique_constraints("listings")}
    assert set(uqs.keys()) == {"uq_listings_idempotency_key"}
    assert uqs["uq_listings_idempotency_key"]["column_names"] == ["idempotency_key"]

    # Check constraints match SQLAlchemy metadata exactly by name
    sa_check_names = {
        c.name for c in listings_table.constraints if isinstance(c, CheckConstraint)
    }
    assert check_names == sa_check_names

    # Secondary indexes match SQLAlchemy metadata exactly by name
    sa_index_names = {idx.name for idx in listings_table.indexes}
    db_secondary_index_names = {
        idx["name"] for idx in inspector.get_indexes("listings")
    } - {"uq_listings_idempotency_key"}
    assert db_secondary_index_names == sa_index_names
    assert len(sa_index_names) == 7

    # Verify exact ordering/predicates on PostgreSQL index definitions.
    assert "created_at DESC, id DESC" in pg_index_defs["ix_listings_created_at_id_desc"]
    assert (
        "seller_id, created_at DESC, id DESC"
        in pg_index_defs["ix_listings_seller_created_at_id_desc"]
    )
    assert (
        "status, created_at DESC, id DESC"
        in pg_index_defs["ix_listings_status_created_at_id_desc"]
    )
    assert "(seller_id, category_id, price_vnd)" in pg_index_defs[
        "ix_listings_active_duplicate_candidates"
    ]
    assert (
        "WHERE (status = ANY (ARRAY['auto_approved'::text, 'published'::text]))"
        in pg_index_defs["ix_listings_active_duplicate_candidates"]
    )
    assert "next_attempt_at NULLS FIRST, created_at, id" in pg_index_defs[
        "ix_listings_pending_work"
    ]
    assert (
        "WHERE ((status = 'pending'::text) AND (processing_blocked_at IS NULL))"
        in pg_index_defs["ix_listings_pending_work"]
    )
    assert "(created_at, id)" in pg_index_defs["ix_listings_publish_recovery"]
    assert "WHERE (status = 'auto_approved'::text)" in pg_index_defs[
        "ix_listings_publish_recovery"
    ]
    assert "(published_at, id)" in pg_index_defs["ix_listings_expiry_candidates"]
    assert "WHERE (status = 'published'::text)" in pg_index_defs["ix_listings_expiry_candidates"]

    # No table/column/constraint/index drift detected by Alembic autogenerate.
    assert diffs == []


# ---------------------------------------------------------------------------
# 3. Lifecycle matrix (all 9 valid rows + invalid and 3VL UNKNOWN cases)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("case_name", "overrides", "expected_current_outcome", "expected_decided_at"),
    [
        (
            "1_pending",
            {"status": "pending"},
            None,
            None,
        ),
        (
            "2_auto_approved_from_automated",
            {
                "status": "auto_approved",
                "automated_outcome": "approved",
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
            },
            AutomatedOutcome.APPROVED,
            _T1,
        ),
        (
            "3_auto_rejected",
            {
                "status": "auto_rejected",
                "automated_outcome": "rejected",
                "automated_reasons": _AUTO_REJECTED_REASONS,
                "automated_decided_at": _T1,
            },
            AutomatedOutcome.REJECTED,
            _T1,
        ),
        (
            "4_needs_human",
            {
                "status": "needs_human",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
            },
            AutomatedOutcome.ESCALATED,
            _T1,
        ),
        (
            "5_published_from_automated",
            {
                "status": "published",
                "automated_outcome": "approved",
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
                "published_at": _T3,
            },
            AutomatedOutcome.APPROVED,
            _T1,
        ),
        (
            "6_published_from_human",
            {
                "status": "published",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "human_outcome": "approved",
                "human_reasons": _HUMAN_APPROVED_REASONS,
                "human_decided_at": _T2,
                "published_at": _T3,
            },
            HumanOutcome.APPROVED,
            _T2,
        ),
        (
            "7_rejected_by_human",
            {
                "status": "rejected",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "human_outcome": "rejected",
                "human_reasons": _HUMAN_REJECTED_REASONS,
                "human_decided_at": _T2,
            },
            HumanOutcome.REJECTED,
            _T2,
        ),
        (
            "8_expired_from_automated",
            {
                "status": "expired",
                "automated_outcome": "approved",
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
                "published_at": _T3,
                "expired_at": _T4,
            },
            AutomatedOutcome.APPROVED,
            _T1,
        ),
        (
            "9_expired_from_human",
            {
                "status": "expired",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "human_outcome": "approved",
                "human_reasons": _HUMAN_APPROVED_REASONS,
                "human_decided_at": _T2,
                "published_at": _T3,
                "expired_at": _T4,
            },
            HumanOutcome.APPROVED,
            _T2,
        ),
    ],
)
def test_all_nine_valid_lifecycle_matrix_rows_succeed(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
    case_name: str,
    overrides: dict[str, Any],
    expected_current_outcome: AutomatedOutcome | HumanOutcome | None,
    expected_decided_at: datetime | None,
) -> None:
    _bootstrap_db(database_url, seed_dir, alembic_ini_path)
    listing_id = uuid4()

    with clean_db_engine.begin() as conn:
        conn.execute(
            insert(listings_table).values(**_base_listing_values(id=listing_id, **overrides))
        )
        record = get_listing_by_id(conn, listing_id)

    assert record is not None, case_name
    assert record.status == ListingStatus(overrides["status"])
    assert record.current_outcome == expected_current_outcome
    assert record.current_decided_at == expected_decided_at
    if overrides.get("human_reasons") is not None:
        assert record.human_reasons == overrides["human_reasons"]
        assert record.human_reasons[0]["detail"]["moderator_id"] == "mod-42"


@pytest.mark.parametrize(
    ("case_name", "overrides"),
    [
        # Invalid status values
        ("invalid_status_draft", {"status": "draft"}),
        ("invalid_status_empty", {"status": ""}),
        # Invalid outcome values
        (
            "invalid_automated_outcome",
            {
                "status": "auto_approved",
                "automated_outcome": "invalid",
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
            },
        ),
        (
            "invalid_human_outcome_escalated",
            {
                "status": "needs_human",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "human_outcome": "escalated",
                "human_reasons": _HUMAN_APPROVED_REASONS,
                "human_decided_at": _T2,
            },
        ),
        # Three-valued logic (UNKNOWN) traps under naive CHECK constraints
        ("3vl_auto_approved_null_outcomes", {"status": "auto_approved"}),
        (
            "3vl_auto_approved_escalated_without_human",
            {
                "status": "auto_approved",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
            },
        ),
        ("3vl_auto_rejected_null_automated", {"status": "auto_rejected"}),
        ("3vl_needs_human_null_automated", {"status": "needs_human"}),
        (
            "3vl_published_null_outcomes",
            {"status": "published", "published_at": _T3},
        ),
        (
            "3vl_published_escalated_null_human",
            {
                "status": "published",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "published_at": _T3,
            },
        ),
        (
            "3vl_rejected_escalated_null_human",
            {
                "status": "rejected",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
            },
        ),
        (
            "3vl_rejected_null_automated_with_human",
            {
                "status": "rejected",
                "human_outcome": "rejected",
                "human_reasons": _HUMAN_REJECTED_REASONS,
                "human_decided_at": _T2,
            },
        ),
        (
            "3vl_expired_escalated_null_human",
            {
                "status": "expired",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "published_at": _T3,
                "expired_at": _T4,
            },
        ),
        # Invalid status/outcome combinations
        (
            "auto_approved_escalated_with_human_approved",
            {
                "status": "auto_approved",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "human_outcome": "approved",
                "human_reasons": _HUMAN_APPROVED_REASONS,
                "human_decided_at": _T2,
            },
        ),
        (
            "pending_with_automated_result",
            {
                "status": "pending",
                "automated_outcome": "approved",
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
            },
        ),
        (
            "auto_approved_both_approved_and_human_approved",
            {
                "status": "auto_approved",
                "automated_outcome": "approved",
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
                "human_outcome": "approved",
                "human_reasons": _HUMAN_APPROVED_REASONS,
                "human_decided_at": _T2,
            },
        ),
        (
            "auto_approved_with_rejected_automated",
            {
                "status": "auto_approved",
                "automated_outcome": "rejected",
                "automated_reasons": _AUTO_REJECTED_REASONS,
                "automated_decided_at": _T1,
            },
        ),
        (
            "needs_human_with_human_outcome",
            {
                "status": "needs_human",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "human_outcome": "approved",
                "human_reasons": _HUMAN_APPROVED_REASONS,
                "human_decided_at": _T2,
            },
        ),
        (
            "rejected_with_approved_automated",
            {
                "status": "rejected",
                "automated_outcome": "approved",
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
                "human_outcome": "rejected",
                "human_reasons": _HUMAN_REJECTED_REASONS,
                "human_decided_at": _T2,
            },
        ),
        # Invalid lifecycle timestamp combinations
        ("pending_with_published_at", {"status": "pending", "published_at": _T3}),
        ("pending_with_expired_at", {"status": "pending", "expired_at": _T4}),
        (
            "auto_approved_with_published_at",
            {
                "status": "auto_approved",
                "automated_outcome": "approved",
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
                "published_at": _T3,
            },
        ),
        (
            "published_missing_published_at",
            {
                "status": "published",
                "automated_outcome": "approved",
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
                "published_at": None,
            },
        ),
        (
            "published_with_expired_at",
            {
                "status": "published",
                "automated_outcome": "approved",
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
                "published_at": _T3,
                "expired_at": _T4,
            },
        ),
        (
            "expired_missing_expired_at",
            {
                "status": "expired",
                "automated_outcome": "approved",
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
                "published_at": _T3,
                "expired_at": None,
            },
        ),
        (
            "expired_missing_published_at",
            {
                "status": "expired",
                "automated_outcome": "approved",
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": _T1,
                "published_at": None,
                "expired_at": _T4,
            },
        ),
        # Incomplete phase triples
        (
            "automated_missing_reasons",
            {
                "status": "auto_approved",
                "automated_outcome": "approved",
                "automated_reasons": None,
                "automated_decided_at": _T1,
            },
        ),
        (
            "automated_missing_decided_at",
            {
                "status": "auto_approved",
                "automated_outcome": "approved",
                "automated_reasons": _AUTO_APPROVED_REASONS,
                "automated_decided_at": None,
            },
        ),
        (
            "pending_with_stray_automated_reasons",
            {"status": "pending", "automated_reasons": _AUTO_APPROVED_REASONS},
        ),
        (
            "pending_with_stray_automated_decided_at",
            {"status": "pending", "automated_decided_at": _T1},
        ),
        (
            "human_missing_reasons",
            {
                "status": "rejected",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "human_outcome": "rejected",
                "human_reasons": None,
                "human_decided_at": _T2,
            },
        ),
        (
            "human_missing_decided_at",
            {
                "status": "rejected",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "human_outcome": "rejected",
                "human_reasons": _HUMAN_REJECTED_REASONS,
                "human_decided_at": None,
            },
        ),
        (
            "needs_human_with_stray_human_reasons",
            {
                "status": "needs_human",
                "automated_outcome": "escalated",
                "automated_reasons": _AUTO_ESCALATED_REASONS,
                "automated_decided_at": _T1,
                "human_reasons": _HUMAN_APPROVED_REASONS,
            },
        ),
    ],
)
def test_invalid_lifecycle_and_phase_combinations_are_rejected(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
    case_name: str,
    overrides: dict[str, Any],
) -> None:
    _bootstrap_db(database_url, seed_dir, alembic_ini_path)

    with pytest.raises(IntegrityError), clean_db_engine.begin() as conn:
        conn.execute(insert(listings_table).values(**_base_listing_values(**overrides)))


# ---------------------------------------------------------------------------
# 4. SQL NULL vs JSON null, JSON container types, and key/payload pairing
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("case_name", "key", "raw_payload_sql"),
    [
        ("key_without_payload", "key-only", "NULL"),
        ("payload_without_key", None, "'{\"seller_id\": \"s-1001\"}'::jsonb"),
        ("empty_key_with_payload", "", "'{\"seller_id\": \"s-1001\"}'::jsonb"),
        ("key_with_json_null_payload", "key-json-null", "'null'::jsonb"),
        ("key_with_json_array_payload", "key-json-array", "'[1, 2]'::jsonb"),
        ("key_with_json_number_payload", "key-json-number", "'123'::jsonb"),
        ("key_with_json_string_payload", "key-json-string", "'\"hello\"'::jsonb"),
        ("key_with_json_bool_payload", "key-json-bool", "'true'::jsonb"),
    ],
)
def test_idempotency_key_payload_pairing_and_json_null_distinction(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
    case_name: str,
    key: str | None,
    raw_payload_sql: str,
) -> None:
    _bootstrap_db(database_url, seed_dir, alembic_ini_path)

    with pytest.raises(IntegrityError), clean_db_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO listings ("
                "id, seller_id, category_id, title, description, price_vnd, "
                "normalized_title, normalized_description, idempotency_key, submission_payload"
                ") VALUES ("
                ":id, 's-1001', 'c-phones', 'Title', 'Desc', 1000, "
                f"'title', 'desc', :key, {raw_payload_sql})"
            ),
            {"id": uuid4(), "key": key},
        )


@pytest.mark.parametrize(
    ("column_phase", "raw_json_sql"),
    [
        ("automated", "'null'::jsonb"),
        ("automated", "'{}'::jsonb"),
        ("automated", "'\"R1\"'::jsonb"),
        ("automated", "'123'::jsonb"),
        ("automated", "'true'::jsonb"),
        ("human", "'null'::jsonb"),
        ("human", "'{}'::jsonb"),
        ("human", "'\"HUMAN\"'::jsonb"),
        ("human", "'123'::jsonb"),
        ("human", "'false'::jsonb"),
    ],
)
def test_reasons_reject_json_null_and_non_array_containers(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
    column_phase: str,
    raw_json_sql: str,
) -> None:
    _bootstrap_db(database_url, seed_dir, alembic_ini_path)

    with pytest.raises(IntegrityError), clean_db_engine.begin() as conn:
        if column_phase == "automated":
            conn.execute(
                text(
                    "INSERT INTO listings ("
                    "id, seller_id, category_id, title, description, price_vnd, status, "
                    "normalized_title, normalized_description, "
                    "automated_outcome, automated_reasons, automated_decided_at"
                    ") VALUES ("
                    ":id, 's-1001', 'c-phones', 'Title', 'Desc', 1000, 'auto_approved', "
                    f"'title', 'desc', 'approved', {raw_json_sql}, :t1)"
                ),
                {"id": uuid4(), "t1": _T1},
            )
        else:
            conn.execute(
                text(
                    "INSERT INTO listings ("
                    "id, seller_id, category_id, title, description, price_vnd, status, "
                    "normalized_title, normalized_description, "
                    "automated_outcome, automated_reasons, automated_decided_at, "
                    "human_outcome, human_reasons, human_decided_at"
                    ") VALUES ("
                    ":id, 's-1001', 'c-phones', 'Title', 'Desc', 1000, 'rejected', "
                    "'title', 'desc', 'escalated', '[]'::jsonb, :t1, "
                    f"'rejected', {raw_json_sql}, :t2)"
                ),
                {"id": uuid4(), "t1": _T1, "t2": _T2},
            )


# ---------------------------------------------------------------------------
# 5. Idempotency uniqueness, NULL keys, case variants, and JSONB equality
# ---------------------------------------------------------------------------


def test_idempotency_uniqueness_multiple_nulls_and_case_variants(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap_db(database_url, seed_dir, alembic_ini_path)

    payload = {"seller_id": "s-1001", "unknown_client_tag": "v1"}

    with clean_db_engine.begin() as conn:
        # Multiple SQL NULL keys are valid.
        conn.execute(insert(listings_table).values(**_base_listing_values()))
        conn.execute(insert(listings_table).values(**_base_listing_values()))
        # Distinct case variants are valid simultaneously.
        conn.execute(
            insert(listings_table).values(
                **_base_listing_values(idempotency_key="Key-Alpha-1", submission_payload=payload)
            )
        )
        conn.execute(
            insert(listings_table).values(
                **_base_listing_values(idempotency_key="key-alpha-1", submission_payload=payload)
            )
        )

    # Duplicate exact non-null key must fail.
    with pytest.raises(IntegrityError), clean_db_engine.begin() as conn:
        conn.execute(
            insert(listings_table).values(
                **_base_listing_values(idempotency_key="Key-Alpha-1", submission_payload=payload)
            )
        )


@pytest.mark.parametrize(
    ("stored_json", "candidate_json", "expected_equal"),
    [
        # Object key order is immaterial
        (
            '{"seller_id":"s-1001","price_vnd":6000000,"extra":{"b":2,"a":1}}',
            '{"extra":{"a":1,"b":2},"price_vnd":6000000,"seller_id":"s-1001"}',
            True,
        ),
        # Array order matters
        (
            '{"tags":["a","b"]}',
            '{"tags":["b","a"]}',
            False,
        ),
        # JSON types remain distinct
        ('{"v":1}', '{"v":"1"}', False),
        ('{"v":true}', '{"v":"true"}', False),
        ('{"v":1}', '{"v":true}', False),
        ('{"v":null}', '{"v":"null"}', False),
        ('{}', '{"v":null}', False),
        # Large numbers retain precision when avoiding float conversion
        (
            '{"price_vnd":9223372036854775807}',
            '{"price_vnd":9223372036854775807}',
            True,
        ),
        (
            '{"price_vnd":9223372036854775807}',
            '{"price_vnd":9223372036854775806}',
            False,
        ),
        (
            '{"n":9007199254740993}',
            '{"n":9007199254740992}',
            False,
        ),
        # JSON numbers 1 and 1.0 compare equal in PostgreSQL JSONB
        ('{"n":1}', '{"n":1.0}', True),
        # Unknown fields are retained and compared
        (
            '{"seller_id":"s-1001","unknown_field":"x"}',
            '{"seller_id":"s-1001","unknown_field":"y"}',
            False,
        ),
        (
            '{"seller_id":"s-1001","unknown_field":"x"}',
            '{"seller_id":"s-1001"}',
            False,
        ),
    ],
)
def test_postgresql_jsonb_equality_semantics(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
    stored_json: str,
    candidate_json: str,
    expected_equal: bool,
) -> None:
    _bootstrap_db(database_url, seed_dir, alembic_ini_path)
    listing_id = uuid4()

    with clean_db_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO listings ("
                "id, seller_id, category_id, title, description, price_vnd, "
                "normalized_title, normalized_description, idempotency_key, submission_payload"
                ") VALUES ("
                ":id, 's-1001', 'c-phones', 'Title', 'Desc', 1000, "
                "'title', 'desc', :key, CAST(:stored_json AS jsonb))"
            ),
            {"id": listing_id, "key": f"k-{listing_id}", "stored_json": stored_json},
        )
        is_equal = conn.execute(
            text(
                "SELECT submission_payload = CAST(:candidate_json AS jsonb) "
                "FROM listings WHERE id = :id"
            ),
            {"id": listing_id, "candidate_json": candidate_json},
        ).scalar_one()

    assert is_equal is expected_equal


# ---------------------------------------------------------------------------
# 6. Foreign keys, restrictive delete, boundaries, counters, and int64 overflow
# ---------------------------------------------------------------------------


def test_foreign_keys_and_restrictive_deletion(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap_db(database_url, seed_dir, alembic_ini_path)

    with pytest.raises(IntegrityError), clean_db_engine.begin() as conn:
        conn.execute(insert(listings_table).values(**_base_listing_values(seller_id="s-unknown")))

    with pytest.raises(IntegrityError), clean_db_engine.begin() as conn:
        conn.execute(insert(listings_table).values(**_base_listing_values(category_id="c-unknown")))

    with clean_db_engine.begin() as conn:
        conn.execute(insert(listings_table).values(**_base_listing_values()))

    # Restrictive FK deletion blocks removing referenced seller or category.
    with pytest.raises(IntegrityError), clean_db_engine.begin() as conn:
        conn.execute(text("DELETE FROM sellers WHERE id = 's-1001'"))

    with pytest.raises(IntegrityError), clean_db_engine.begin() as conn:
        conn.execute(text("DELETE FROM categories WHERE id = 'c-phones'"))


def test_value_boundaries_counters_and_int64_overflow(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap_db(database_url, seed_dir, alembic_ini_path)

    # Valid boundary inserts: whitespace-only title, empty description, max lengths,
    # zero price, int64 max price & retry_generation, max 128-char key.
    with clean_db_engine.begin() as conn:
        ws_record = insert_listing(
            conn,
            listing_id=uuid4(),
            seller_id="s-1001",
            category_id="c-phones",
            title="   ",
            description="",
            price_vnd=0,
        )
        assert ws_record.title == "   "
        assert ws_record.normalized_title == ""
        assert ws_record.description == ""
        assert ws_record.normalized_description == ""

        max_record = insert_listing(
            conn,
            listing_id=uuid4(),
            seller_id="s-1001",
            category_id="c-phones",
            title="A" * 200,
            description="D" * 5000,
            price_vnd=_INT64_MAX,
            idempotency_key="k" * 128,
            submission_payload={"ok": True},
            failure_count=0,
            retry_generation=_INT64_MAX,
        )
        assert max_record.price_vnd == _INT64_MAX
        assert max_record.retry_generation == _INT64_MAX
        assert len(max_record.title) == 200
        assert len(max_record.description) == 5000

    # Check-constraint boundary violations
    for invalid_overrides in [
        {"title": ""},
        {"title": "A" * 201},
        {"description": "D" * 5001},
        {"price_vnd": -1},
        {"failure_count": -1},
        {"retry_generation": -1},
    ]:
        with pytest.raises(IntegrityError), clean_db_engine.begin() as conn:
            conn.execute(insert(listings_table).values(**_base_listing_values(**invalid_overrides)))

    # VARCHAR(128) overflow on idempotency_key
    with pytest.raises(DataError), clean_db_engine.begin() as conn:
        conn.execute(
            insert(listings_table).values(
                **_base_listing_values(
                    idempotency_key="k" * 129,
                    submission_payload={"ok": True},
                )
            )
        )

    # PostgreSQL BIGINT overflow (> signed int64 max) on price_vnd and retry_generation
    with pytest.raises(DataError), clean_db_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO listings ("
                "id, seller_id, category_id, title, description, price_vnd, "
                "normalized_title, normalized_description"
                ") VALUES ("
                f":id, 's-1001', 'c-phones', 'Title', 'Desc', {_INT64_OVERFLOW}, 'title', 'desc')"
            ),
            {"id": uuid4()},
        )

    with pytest.raises(DataError), clean_db_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO listings ("
                "id, seller_id, category_id, title, description, price_vnd, "
                "normalized_title, normalized_description, retry_generation"
                ") VALUES ("
                f":id, 's-1001', 'c-phones', 'Title', 'Desc', 1000, "
                f"'title', 'desc', {_INT64_OVERFLOW})"
            ),
            {"id": uuid4()},
        )


# ---------------------------------------------------------------------------
# 7. Original text preservation, Unicode normalization, collations, joins,
#    non-unique active duplicate identity, caller-owned connection, query shapes
# ---------------------------------------------------------------------------


def test_original_text_collations_joins_duplicate_non_uniqueness_and_caller_tx(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap_db(database_url, seed_dir, alembic_ini_path)

    raw_title = "  Đie\u0302\u0323n   Thoa\u0323i  iPhone 15!  "
    raw_desc = "Hàng\tMới\u00a099%, fullbox"
    id_auto = uuid4()
    id_pub = uuid4()

    with clean_db_engine.begin() as conn:
        # Two active listings with the exact same duplicate identity are allowed by schema
        # (cross-row active-identity arbitration is enforced in application transactions).
        r1 = insert_listing(
            conn,
            listing_id=id_auto,
            seller_id="s-1001",
            category_id="c-phones",
            title=raw_title,
            description=raw_desc,
            price_vnd=6_000_000,
            status=ListingStatus.AUTO_APPROVED,
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=_AUTO_APPROVED_REASONS,
            automated_decided_at=_T1,
        )
        r2 = insert_listing(
            conn,
            listing_id=id_pub,
            seller_id="s-1001",
            category_id="c-phones",
            title="điện thoại iphone 15!",
            description="hàng mới 99%, fullbox",
            price_vnd=6_000_000,
            status=ListingStatus.PUBLISHED,
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=_AUTO_APPROVED_REASONS,
            automated_decided_at=_T1,
            published_at=_T3,
        )

        # Original text preserved verbatim; normalized text matches across NFD/NFC/whitespace.
        assert r1.title == raw_title
        assert r1.description == raw_desc
        assert r1.normalized_title == "điện thoại iphone 15!"
        assert r1.normalized_description == "hàng mới 99%, fullbox"
        assert r1.normalized_title == r2.normalized_title
        assert r1.normalized_description == r2.normalized_description

        # Joins against reference tables succeed without collation mismatch.
        joined = conn.execute(
            select(
                listings_table.c.id,
                sellers_table.c.name.label("seller_name"),
                categories_table.c.name.label("category_name"),
            )
            .join(sellers_table, listings_table.c.seller_id == sellers_table.c.id)
            .join(categories_table, listings_table.c.category_id == categories_table.c.id)
            .where(listings_table.c.id == id_auto)
        ).mappings().one()
        assert joined["id"] == id_auto
        assert joined["seller_name"]
        assert joined["category_name"] == "Mobile Phones"

        # Case-sensitive, deterministic comparisons on stored identity fields.
        exact_hits = conn.execute(
            select(listings_table.c.id).where(
                listings_table.c.seller_id == "s-1001",
                listings_table.c.category_id == "c-phones",
                listings_table.c.price_vnd == 6_000_000,
                listings_table.c.normalized_title == "điện thoại iphone 15!",
                listings_table.c.normalized_description == "hàng mới 99%, fullbox",
            )
        ).scalars().all()
        assert set(exact_hits) == {id_auto, id_pub}

        wrong_case_title = conn.execute(
            select(listings_table.c.id).where(
                listings_table.c.normalized_title == "Điện Thoại iPhone 15!"
            )
        ).scalars().all()
        assert wrong_case_title == []

        wrong_case_seller = conn.execute(
            select(listings_table.c.id).where(listings_table.c.seller_id == "S-1001")
        ).scalars().all()
        assert wrong_case_seller == []

    # Verify caller-owned connection helper never commits independently.
    rolled_back_id = uuid4()
    with clean_db_engine.connect() as conn:
        tx = conn.begin()
        insert_listing(
            conn,
            listing_id=rolled_back_id,
            seller_id="s-1001",
            category_id="c-phones",
            title="Rolled back",
            description="Must not persist",
            price_vnd=100,
        )
        tx.rollback()

    with clean_db_engine.connect() as conn:
        assert get_listing_by_id(conn, rolled_back_id) is None


def test_documented_access_path_queries_return_expected_ordering(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    _bootstrap_db(database_url, seed_dir, alembic_ini_path)

    now = datetime.now(UTC)
    p_fresh_early = uuid4()
    p_fresh_late = uuid4()
    p_retry_due = uuid4()
    p_retry_future = uuid4()
    p_blocked = uuid4()
    aa_early = uuid4()
    aa_late = uuid4()
    pub_old = uuid4()
    pub_recent = uuid4()

    with clean_db_engine.begin() as conn:
        # Pending rows: 2 fresh (NULL next_attempt_at), 1 due retry, 1 future retry, 1 blocked
        insert_listing(
            conn,
            listing_id=p_fresh_early,
            seller_id="s-1001",
            category_id="c-phones",
            title="Fresh early",
            description="",
            price_vnd=1_000,
            created_at=now - timedelta(minutes=10),
        )
        insert_listing(
            conn,
            listing_id=p_fresh_late,
            seller_id="s-1002",
            category_id="c-phones",
            title="Fresh late",
            description="",
            price_vnd=1_000,
            created_at=now - timedelta(minutes=5),
        )
        insert_listing(
            conn,
            listing_id=p_retry_due,
            seller_id="s-1001",
            category_id="c-phones",
            title="Retry due",
            description="",
            price_vnd=1_000,
            created_at=now - timedelta(minutes=15),
            failure_count=1,
            next_attempt_at=now - timedelta(seconds=30),
        )
        insert_listing(
            conn,
            listing_id=p_retry_future,
            seller_id="s-1001",
            category_id="c-phones",
            title="Retry future",
            description="",
            price_vnd=1_000,
            created_at=now - timedelta(minutes=20),
            failure_count=2,
            next_attempt_at=now + timedelta(minutes=5),
        )
        insert_listing(
            conn,
            listing_id=p_blocked,
            seller_id="s-1001",
            category_id="c-phones",
            title="Blocked",
            description="",
            price_vnd=1_000,
            created_at=now - timedelta(minutes=30),
            failure_count=5,
            processing_blocked_at=now - timedelta(minutes=1),
        )

        # Publication recovery rows (automated approvals awaiting publication)
        insert_listing(
            conn,
            listing_id=aa_early,
            seller_id="s-1001",
            category_id="c-phones",
            title="Auto approved early",
            description="",
            price_vnd=2_000,
            status=ListingStatus.AUTO_APPROVED,
            created_at=now - timedelta(minutes=8),
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=_AUTO_APPROVED_REASONS,
            automated_decided_at=now - timedelta(minutes=7),
        )
        insert_listing(
            conn,
            listing_id=aa_late,
            seller_id="s-1002",
            category_id="c-phones",
            title="Auto approved late",
            description="",
            price_vnd=2_000,
            status=ListingStatus.AUTO_APPROVED,
            created_at=now - timedelta(minutes=6),
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=_AUTO_APPROVED_REASONS,
            automated_decided_at=now - timedelta(minutes=5),
        )

        # Published rows for expiry candidates (automated and human-approved paths)
        insert_listing(
            conn,
            listing_id=pub_old,
            seller_id="s-1001",
            category_id="c-phones",
            title="Published old",
            description="",
            price_vnd=3_000,
            status=ListingStatus.PUBLISHED,
            created_at=now - timedelta(hours=3),
            automated_outcome=AutomatedOutcome.APPROVED,
            automated_reasons=_AUTO_APPROVED_REASONS,
            automated_decided_at=now - timedelta(hours=3),
            published_at=now - timedelta(hours=2),
        )
        insert_listing(
            conn,
            listing_id=pub_recent,
            seller_id="s-1002",
            category_id="c-phones",
            title="Published recent by human",
            description="",
            price_vnd=3_000,
            status=ListingStatus.PUBLISHED,
            created_at=now - timedelta(minutes=3),
            automated_outcome=AutomatedOutcome.ESCALATED,
            automated_reasons=_AUTO_ESCALATED_REASONS,
            automated_decided_at=now - timedelta(minutes=3),
            human_outcome=HumanOutcome.APPROVED,
            human_reasons=_HUMAN_APPROVED_REASONS,
            human_decided_at=now - timedelta(minutes=2),
            published_at=now - timedelta(minutes=2),
        )

    with clean_db_engine.connect() as conn:
        # Pending moderation: NULL next_attempt_at first, then due retries;
        # future retries and blocked rows are excluded.
        pending_ids = conn.execute(
            select(listings_table.c.id)
            .where(
                listings_table.c.status == ListingStatus.PENDING.value,
                listings_table.c.processing_blocked_at.is_(None),
                (
                    listings_table.c.next_attempt_at.is_(None)
                    | (listings_table.c.next_attempt_at <= func.now())
                ),
            )
            .order_by(
                listings_table.c.next_attempt_at.asc().nulls_first(),
                listings_table.c.created_at.asc(),
                listings_table.c.id.asc(),
            )
        ).scalars().all()
        assert pending_ids == [p_fresh_early, p_fresh_late, p_retry_due]

        # Publication recovery: automated auto_approved rows in created_at ASC, id ASC order
        recovery_ids = conn.execute(
            select(listings_table.c.id)
            .where(listings_table.c.status == ListingStatus.AUTO_APPROVED.value)
            .order_by(listings_table.c.created_at.asc(), listings_table.c.id.asc())
        ).scalars().all()
        assert recovery_ids == [aa_early, aa_late]

        # Expiry candidates: published rows older than 1 hour using PostgreSQL clock
        expiry_ids = conn.execute(
            text(
                "SELECT id FROM listings "
                "WHERE status = 'published' "
                "AND published_at <= now() - make_interval(secs => :ttl_secs) "
                "ORDER BY published_at ASC, id ASC"
            ),
            {"ttl_secs": 3600},
        ).scalars().all()
        assert expiry_ids == [pub_old]

        # Newest-first seller-filtered listing read
        s1002_ids = conn.execute(
            select(listings_table.c.id)
            .where(listings_table.c.seller_id == "s-1002")
            .order_by(listings_table.c.created_at.desc(), listings_table.c.id.desc())
        ).scalars().all()
        assert s1002_ids == [pub_recent, p_fresh_late, aa_late]
