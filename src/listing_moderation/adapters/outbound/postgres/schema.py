from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    ForeignKeyConstraint,
    Index,
    Integer,
    MetaData,
    PrimaryKeyConstraint,
    SmallInteger,
    String,
    Table,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB, UUID

metadata = MetaData()

sellers_table = Table(
    "sellers",
    metadata,
    Column("id", Text, primary_key=True),
    Column("name", Text, nullable=False),
    Column("trust_score", Integer, nullable=False),
    Column("verified", Boolean, nullable=False),
    Column("note", Text, nullable=False, server_default=""),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint("btrim(id) <> ''", name="ck_sellers_id_nonempty"),
    CheckConstraint("btrim(name) <> ''", name="ck_sellers_name_nonempty"),
    CheckConstraint(
        "trust_score >= 0 AND trust_score <= 100",
        name="ck_sellers_trust_score_range",
    ),
)

categories_table = Table(
    "categories",
    metadata,
    Column("id", Text, primary_key=True),
    Column("name", Text, nullable=False),
    Column("median_price_vnd", BigInteger, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint("btrim(id) <> ''", name="ck_categories_id_nonempty"),
    CheckConstraint("btrim(name) <> ''", name="ck_categories_name_nonempty"),
    CheckConstraint("median_price_vnd >= 0", name="ck_categories_median_price_nonnegative"),
)

banned_keywords_table = Table(
    "banned_keywords",
    metadata,
    Column("normalized_term", Text, primary_key=True),
    Column("term", Text, nullable=False),
    Column("updated_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint(
        "btrim(normalized_term) <> ''",
        name="ck_banned_keywords_normalized_term_nonempty",
    ),
    CheckConstraint("btrim(term) <> ''", name="ck_banned_keywords_term_nonempty"),
)

bootstrap_state_table = Table(
    "bootstrap_state",
    metadata,
    Column("id", SmallInteger, primary_key=True),
    Column("status", Text, nullable=False),
    Column("seed_checksum", Text, nullable=False),
    Column("completed_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    CheckConstraint("id = 1", name="ck_bootstrap_state_singleton"),
    CheckConstraint("status = 'ready'", name="ck_bootstrap_state_status_ready"),
    CheckConstraint("btrim(seed_checksum) <> ''", name="ck_bootstrap_state_checksum_nonempty"),
)

_LISTINGS_IDEMPOTENCY_CONSISTENCY_SQL = (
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

_LISTINGS_AUTOMATED_RESULT_CONSISTENCY_SQL = (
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

_LISTINGS_HUMAN_RESULT_CONSISTENCY_SQL = (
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

_LISTINGS_LIFECYCLE_MATRIX_SQL = (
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

listings_table = Table(
    "listings",
    metadata,
    # Listing core (8 columns)
    Column("id", UUID(as_uuid=True), nullable=False),
    Column("seller_id", Text, nullable=False),
    Column("category_id", Text, nullable=False),
    Column("title", Text, nullable=False),
    Column("description", Text, nullable=False),
    Column("price_vnd", BigInteger, nullable=False),
    Column("status", Text, nullable=False, server_default=text("'pending'")),
    Column("created_at", DateTime(timezone=True), nullable=False, server_default=func.now()),
    # Idempotency (2 columns)
    Column("idempotency_key", String(length=128, collation="C"), nullable=True),
    Column("submission_payload", JSONB(none_as_null=True), nullable=True),
    # Duplicate identity (2 columns)
    Column("normalized_title", Text(collation="C"), nullable=False),
    Column("normalized_description", Text(collation="C"), nullable=False),
    # Automated result (3 columns)
    Column("automated_outcome", Text, nullable=True),
    Column("automated_reasons", JSONB(none_as_null=True), nullable=True),
    Column("automated_decided_at", DateTime(timezone=True), nullable=True),
    # Human result (3 columns)
    Column("human_outcome", Text, nullable=True),
    Column("human_reasons", JSONB(none_as_null=True), nullable=True),
    Column("human_decided_at", DateTime(timezone=True), nullable=True),
    # Lifecycle (2 columns)
    Column("published_at", DateTime(timezone=True), nullable=True),
    Column("expired_at", DateTime(timezone=True), nullable=True),
    # Retry metadata (6 columns)
    Column("failure_count", Integer, nullable=False, server_default=text("0")),
    Column("next_attempt_at", DateTime(timezone=True), nullable=True),
    Column("last_error_code", Text, nullable=True),
    Column("last_failed_at", DateTime(timezone=True), nullable=True),
    Column("processing_blocked_at", DateTime(timezone=True), nullable=True),
    Column("retry_generation", BigInteger, nullable=False, server_default=text("0")),
    # Named keys and constraints
    PrimaryKeyConstraint("id", name="pk_listings"),
    ForeignKeyConstraint(
        ["seller_id"],
        ["sellers.id"],
        name="fk_listings_seller_id",
        ondelete="RESTRICT",
    ),
    ForeignKeyConstraint(
        ["category_id"],
        ["categories.id"],
        name="fk_listings_category_id",
        ondelete="RESTRICT",
    ),
    UniqueConstraint("idempotency_key", name="uq_listings_idempotency_key"),
    CheckConstraint(
        "(char_length(title) >= 1 AND char_length(title) <= 200) IS TRUE",
        name="ck_listings_title_length",
    ),
    CheckConstraint(
        "(char_length(description) >= 0 AND char_length(description) <= 5000) IS TRUE",
        name="ck_listings_description_length",
    ),
    CheckConstraint(
        "(price_vnd >= 0) IS TRUE",
        name="ck_listings_price_nonnegative",
    ),
    CheckConstraint(
        "(failure_count >= 0) IS TRUE",
        name="ck_listings_failure_count_nonnegative",
    ),
    CheckConstraint(
        "(retry_generation >= 0) IS TRUE",
        name="ck_listings_retry_generation_nonnegative",
    ),
    CheckConstraint(
        "(status IN ('pending', 'auto_approved', 'auto_rejected', "
        "'needs_human', 'published', 'rejected', 'expired')) IS TRUE",
        name="ck_listings_status_valid",
    ),
    CheckConstraint(
        _LISTINGS_IDEMPOTENCY_CONSISTENCY_SQL,
        name="ck_listings_idempotency_consistency",
    ),
    CheckConstraint(
        _LISTINGS_AUTOMATED_RESULT_CONSISTENCY_SQL,
        name="ck_listings_automated_result_consistency",
    ),
    CheckConstraint(
        _LISTINGS_HUMAN_RESULT_CONSISTENCY_SQL,
        name="ck_listings_human_result_consistency",
    ),
    CheckConstraint(
        _LISTINGS_LIFECYCLE_MATRIX_SQL,
        name="ck_listings_lifecycle_matrix",
    ),
)

Index(
    "ix_listings_created_at_id_desc",
    listings_table.c.created_at.desc(),
    listings_table.c.id.desc(),
)
Index(
    "ix_listings_seller_created_at_id_desc",
    listings_table.c.seller_id,
    listings_table.c.created_at.desc(),
    listings_table.c.id.desc(),
)
Index(
    "ix_listings_status_created_at_id_desc",
    listings_table.c.status,
    listings_table.c.created_at.desc(),
    listings_table.c.id.desc(),
)
Index(
    "ix_listings_active_duplicate_candidates",
    listings_table.c.seller_id,
    listings_table.c.category_id,
    listings_table.c.price_vnd,
    postgresql_where=text("status IN ('auto_approved', 'published')"),
)
Index(
    "ix_listings_pending_work",
    listings_table.c.next_attempt_at.asc().nulls_first(),
    listings_table.c.created_at.asc(),
    listings_table.c.id.asc(),
    postgresql_where=text("status = 'pending' AND processing_blocked_at IS NULL"),
)
Index(
    "ix_listings_publish_recovery",
    listings_table.c.created_at.asc(),
    listings_table.c.id.asc(),
    postgresql_where=text("status = 'auto_approved'"),
)
Index(
    "ix_listings_expiry_candidates",
    listings_table.c.published_at.asc(),
    listings_table.c.id.asc(),
    postgresql_where=text("status = 'published'"),
)
