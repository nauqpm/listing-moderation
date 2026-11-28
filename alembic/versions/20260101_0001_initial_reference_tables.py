"""Create reference tables for sellers, categories, banned keywords, and bootstrap state.

Revision ID: 20260101_0001
Revises:
Create Date: 2026-01-01 00:00:00+00:00
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "20260101_0001"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "sellers",
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("trust_score", sa.Integer(), nullable=False),
        sa.Column("verified", sa.Boolean(), nullable=False),
        sa.Column("note", sa.Text(), nullable=False, server_default=sa.text("''")),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.PrimaryKeyConstraint("id", name="pk_sellers"),
        sa.CheckConstraint("btrim(id) <> ''", name="ck_sellers_id_nonempty"),
        sa.CheckConstraint("btrim(name) <> ''", name="ck_sellers_name_nonempty"),
        sa.CheckConstraint(
            "trust_score >= 0 AND trust_score <= 100",
            name="ck_sellers_trust_score_range",
        ),
    )

    op.create_table(
        "categories",
        sa.Column("id", sa.Text(), nullable=False),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("median_price_vnd", sa.BigInteger(), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.PrimaryKeyConstraint("id", name="pk_categories"),
        sa.CheckConstraint("btrim(id) <> ''", name="ck_categories_id_nonempty"),
        sa.CheckConstraint("btrim(name) <> ''", name="ck_categories_name_nonempty"),
        sa.CheckConstraint(
            "median_price_vnd >= 0",
            name="ck_categories_median_price_nonnegative",
        ),
    )

    op.create_table(
        "banned_keywords",
        sa.Column("normalized_term", sa.Text(), nullable=False),
        sa.Column("term", sa.Text(), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.PrimaryKeyConstraint("normalized_term", name="pk_banned_keywords"),
        sa.CheckConstraint(
            "btrim(normalized_term) <> ''",
            name="ck_banned_keywords_normalized_term_nonempty",
        ),
        sa.CheckConstraint(
            "btrim(term) <> ''",
            name="ck_banned_keywords_term_nonempty",
        ),
    )

    op.create_table(
        "bootstrap_state",
        sa.Column("id", sa.SmallInteger(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("seed_checksum", sa.Text(), nullable=False),
        sa.Column(
            "completed_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.PrimaryKeyConstraint("id", name="pk_bootstrap_state"),
        sa.CheckConstraint("id = 1", name="ck_bootstrap_state_singleton"),
        sa.CheckConstraint("status = 'ready'", name="ck_bootstrap_state_status_ready"),
        sa.CheckConstraint(
            "btrim(seed_checksum) <> ''",
            name="ck_bootstrap_state_checksum_nonempty",
        ),
    )


def downgrade() -> None:
    op.drop_table("bootstrap_state")
    op.drop_table("banned_keywords")
    op.drop_table("categories")
    op.drop_table("sellers")
