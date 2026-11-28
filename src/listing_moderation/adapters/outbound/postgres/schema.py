from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Column,
    DateTime,
    Integer,
    MetaData,
    SmallInteger,
    Table,
    Text,
    func,
)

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
