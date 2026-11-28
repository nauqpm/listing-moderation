"""Create listings table with 26-column persistence model, lifecycle constraints, and indexes.

Revision ID: 20260101_0002
Revises: 20260101_0001
Create Date: 2026-01-01 00:01:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "20260101_0002"
down_revision: str | Sequence[str] | None = "20260101_0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


_IDEMPOTENCY_CONSISTENCY_SQL = (
    "("
    "(idempotency_key IS NULL AND submission_payload IS NULL) "
    "OR ("
    "idempotency_key IS NOT NULL "
    "AND char_length(idempotency_key) >= 1 "
    "AND submission_payload IS NOT NULL "
    "AND jsonb_typeof(submission_payload) = 'object'"
    ")"
    ") IS TRUE"
)

_AUTOMATED_RESULT_CONSISTENCY_SQL = (
    "("
    "("
    "automated_outcome IS NULL "
    "AND automated_reasons IS NULL "
    "AND automated_decided_at IS NULL"
    ") "
    "OR ("
    "automated_outcome IS NOT NULL "
    "AND automated_outcome IN ('approved', 'rejected', 'escalated') "
    "AND automated_reasons IS NOT NULL "
    "AND jsonb_typeof(automated_reasons) = 'array' "
    "AND automated_decided_at IS NOT NULL"
    ")"
    ") IS TRUE"
)

_HUMAN_RESULT_CONSISTENCY_SQL = (
    "("
    "("
    "human_outcome IS NULL "
    "AND human_reasons IS NULL "
    "AND human_decided_at IS NULL"
    ") "
    "OR ("
    "human_outcome IS NOT NULL "
    "AND human_outcome IN ('approved', 'rejected') "
    "AND human_reasons IS NOT NULL "
    "AND jsonb_typeof(human_reasons) = 'array' "
    "AND human_decided_at IS NOT NULL"
    ")"
    ") IS TRUE"
)

_LIFECYCLE_MATRIX_SQL = (
    "("
    "("
    "status = 'pending' "
    "AND automated_outcome IS NULL "
    "AND human_outcome IS NULL "
    "AND published_at IS NULL "
    "AND expired_at IS NULL"
    ") "
    "OR ("
    "status = 'auto_approved' "
    "AND automated_outcome IS NOT NULL AND automated_outcome = 'approved' "
    "AND human_outcome IS NULL "
    "AND published_at IS NULL "
    "AND expired_at IS NULL"
    ") "
    "OR ("
    "status = 'auto_rejected' "
    "AND automated_outcome IS NOT NULL AND automated_outcome = 'rejected' "
    "AND human_outcome IS NULL "
    "AND published_at IS NULL "
    "AND expired_at IS NULL"
    ") "
    "OR ("
    "status = 'needs_human' "
    "AND automated_outcome IS NOT NULL AND automated_outcome = 'escalated' "
    "AND human_outcome IS NULL "
    "AND published_at IS NULL "
    "AND expired_at IS NULL"
    ") "
    "OR ("
    "status = 'published' "
    "AND ("
    "(automated_outcome IS NOT NULL AND automated_outcome = 'approved' AND human_outcome IS NULL) "
    "OR ("
    "automated_outcome IS NOT NULL AND automated_outcome = 'escalated' "
    "AND human_outcome IS NOT NULL AND human_outcome = 'approved'"
    ")"
    ") "
    "AND published_at IS NOT NULL "
    "AND expired_at IS NULL"
    ") "
    "OR ("
    "status = 'rejected' "
    "AND automated_outcome IS NOT NULL AND automated_outcome = 'escalated' "
    "AND human_outcome IS NOT NULL AND human_outcome = 'rejected' "
    "AND published_at IS NULL "
    "AND expired_at IS NULL"
    ") "
    "OR ("
    "status = 'expired' "
    "AND ("
    "(automated_outcome IS NOT NULL AND automated_outcome = 'approved' AND human_outcome IS NULL) "
    "OR ("
    "automated_outcome IS NOT NULL AND automated_outcome = 'escalated' "
    "AND human_outcome IS NOT NULL AND human_outcome = 'approved'"
    ")"
    ") "
    "AND published_at IS NOT NULL "
    "AND expired_at IS NOT NULL"
    ")"
    ") IS TRUE"
)


def upgrade() -> None:
    op.create_table(
        "listings",
        # Listing core (8 columns)
        sa.Column("id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("seller_id", sa.Text(), nullable=False),
        sa.Column("category_id", sa.Text(), nullable=False),
        sa.Column("title", sa.Text(), nullable=False),
        sa.Column("description", sa.Text(), nullable=False),
        sa.Column("price_vnd", sa.BigInteger(), nullable=False),
        sa.Column(
            "status",
            sa.Text(),
            nullable=False,
            server_default=sa.text("'pending'"),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        # Idempotency (2 columns)
        sa.Column("idempotency_key", sa.String(length=128, collation="C"), nullable=True),
        sa.Column("submission_payload", postgresql.JSONB(), nullable=True),
        # Duplicate identity (2 columns)
        sa.Column("normalized_title", sa.Text(collation="C"), nullable=False),
        sa.Column("normalized_description", sa.Text(collation="C"), nullable=False),
        # Automated result (3 columns)
        sa.Column("automated_outcome", sa.Text(), nullable=True),
        sa.Column("automated_reasons", postgresql.JSONB(), nullable=True),
        sa.Column("automated_decided_at", sa.DateTime(timezone=True), nullable=True),
        # Human result (3 columns)
        sa.Column("human_outcome", sa.Text(), nullable=True),
        sa.Column("human_reasons", postgresql.JSONB(), nullable=True),
        sa.Column("human_decided_at", sa.DateTime(timezone=True), nullable=True),
        # Lifecycle (2 columns)
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("expired_at", sa.DateTime(timezone=True), nullable=True),
        # Retry metadata (6 columns)
        sa.Column(
            "failure_count",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
        ),
        sa.Column("next_attempt_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error_code", sa.Text(), nullable=True),
        sa.Column("last_failed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("processing_blocked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "retry_generation",
            sa.BigInteger(),
            nullable=False,
            server_default=sa.text("0"),
        ),
        # Keys and named constraints
        sa.PrimaryKeyConstraint("id", name="pk_listings"),
        sa.ForeignKeyConstraint(
            ["seller_id"],
            ["sellers.id"],
            name="fk_listings_seller_id",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["category_id"],
            ["categories.id"],
            name="fk_listings_category_id",
            ondelete="RESTRICT",
        ),
        sa.UniqueConstraint("idempotency_key", name="uq_listings_idempotency_key"),
        sa.CheckConstraint(
            "(char_length(title) >= 1 AND char_length(title) <= 200) IS TRUE",
            name="ck_listings_title_length",
        ),
        sa.CheckConstraint(
            "(char_length(description) >= 0 AND char_length(description) <= 5000) IS TRUE",
            name="ck_listings_description_length",
        ),
        sa.CheckConstraint(
            "(price_vnd >= 0) IS TRUE",
            name="ck_listings_price_nonnegative",
        ),
        sa.CheckConstraint(
            "(failure_count >= 0) IS TRUE",
            name="ck_listings_failure_count_nonnegative",
        ),
        sa.CheckConstraint(
            "(retry_generation >= 0) IS TRUE",
            name="ck_listings_retry_generation_nonnegative",
        ),
        sa.CheckConstraint(
            "(status IN ('pending', 'auto_approved', 'auto_rejected', "
            "'needs_human', 'published', 'rejected', 'expired')) IS TRUE",
            name="ck_listings_status_valid",
        ),
        sa.CheckConstraint(
            _IDEMPOTENCY_CONSISTENCY_SQL,
            name="ck_listings_idempotency_consistency",
        ),
        sa.CheckConstraint(
            _AUTOMATED_RESULT_CONSISTENCY_SQL,
            name="ck_listings_automated_result_consistency",
        ),
        sa.CheckConstraint(
            _HUMAN_RESULT_CONSISTENCY_SQL,
            name="ck_listings_human_result_consistency",
        ),
        sa.CheckConstraint(
            _LIFECYCLE_MATRIX_SQL,
            name="ck_listings_lifecycle_matrix",
        ),
    )

    # Newest-first listing reads (unfiltered, seller-filtered, status-filtered)
    op.create_index(
        "ix_listings_created_at_id_desc",
        "listings",
        [sa.column("created_at").desc(), sa.column("id").desc()],
        unique=False,
    )
    op.create_index(
        "ix_listings_seller_created_at_id_desc",
        "listings",
        ["seller_id", sa.column("created_at").desc(), sa.column("id").desc()],
        unique=False,
    )
    op.create_index(
        "ix_listings_status_created_at_id_desc",
        "listings",
        ["status", sa.column("created_at").desc(), sa.column("id").desc()],
        unique=False,
    )

    # Active duplicate candidate lookup (R3)
    op.create_index(
        "ix_listings_active_duplicate_candidates",
        "listings",
        ["seller_id", "category_id", "price_vnd"],
        unique=False,
        postgresql_where=sa.text("status IN ('auto_approved', 'published')"),
    )

    # Pending moderation work queue (excludes blocked rows; NULL next_attempt_at first)
    op.create_index(
        "ix_listings_pending_work",
        "listings",
        [
            sa.column("next_attempt_at").asc().nulls_first(),
            sa.column("created_at").asc(),
            sa.column("id").asc(),
        ],
        unique=False,
        postgresql_where=sa.text("status = 'pending' AND processing_blocked_at IS NULL"),
    )

    # Publication recovery for automated approvals stored as auto_approved
    op.create_index(
        "ix_listings_publish_recovery",
        "listings",
        [sa.column("created_at").asc(), sa.column("id").asc()],
        unique=False,
        postgresql_where=sa.text("status = 'auto_approved'"),
    )

    # Expiry candidate scan for published listings (TTL comparison stays in query)
    op.create_index(
        "ix_listings_expiry_candidates",
        "listings",
        [sa.column("published_at").asc(), sa.column("id").asc()],
        unique=False,
        postgresql_where=sa.text("status = 'published'"),
    )


def downgrade() -> None:
    op.drop_index("ix_listings_expiry_candidates", table_name="listings")
    op.drop_index("ix_listings_publish_recovery", table_name="listings")
    op.drop_index("ix_listings_pending_work", table_name="listings")
    op.drop_index("ix_listings_active_duplicate_candidates", table_name="listings")
    op.drop_index("ix_listings_status_created_at_id_desc", table_name="listings")
    op.drop_index("ix_listings_seller_created_at_id_desc", table_name="listings")
    op.drop_index("ix_listings_created_at_id_desc", table_name="listings")
    op.drop_table("listings")
