import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, func, insert, select, text, update
from sqlalchemy.exc import IntegrityError

from listing_moderation.adapters.inbound.cli.bootstrap import run_bootstrap
from listing_moderation.adapters.inbound.http.app import create_app
from listing_moderation.adapters.outbound.filesystem.seed_loader import FilesystemSeedLoader
from listing_moderation.adapters.outbound.postgres.migrations import run_migrations
from listing_moderation.adapters.outbound.postgres.repositories import PostgresReferenceDataStore
from listing_moderation.adapters.outbound.postgres.schema import (
    banned_keywords_table,
    bootstrap_state_table,
    categories_table,
    sellers_table,
)
from listing_moderation.config import Settings
from listing_moderation.domain.reference_data import SeedValidationError

pytestmark = pytest.mark.integration


def _settings_for(
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> Settings:
    return Settings(
        database_url=database_url,
        seed_dir=seed_dir,
        alembic_ini_path=alembic_ini_path,
        db_connect_timeout_seconds=3,
        readiness_statement_timeout_ms=2000,
    )


def test_readiness_transitions_only_after_migrations_and_bootstrap(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    app = create_app(settings=settings)

    with TestClient(app) as client:
        # 1. Empty database: livez=200, readyz=503
        assert client.get("/livez").status_code == 200
        assert client.get("/livez").json() == {"status": "ok"}
        assert client.get("/readyz").status_code == 503

        # 2. Schema migrated, but bootstrap has not seeded/completed yet: still 503
        run_migrations(database_url, alembic_ini_path)
        assert client.get("/livez").status_code == 200
        assert client.get("/readyz").status_code == 503

        # 3. Bootstrap completes: readyz=200
        summary = run_bootstrap(settings)
        assert summary.sellers_upserted == 8
        assert summary.categories_upserted == 5
        assert summary.banned_keywords_upserted == 6

        ready_resp = client.get("/readyz")
        assert ready_resp.status_code == 200
        assert ready_resp.json() == {"status": "ok"}

    # Verify exact seeded data in PostgreSQL.
    with clean_db_engine.connect() as conn:
        seller_rows = (
            conn.execute(select(sellers_table).order_by(sellers_table.c.id)).mappings().all()
        )
        category_rows = (
            conn.execute(select(categories_table).order_by(categories_table.c.id)).mappings().all()
        )
        keyword_rows = (
            conn.execute(
                select(banned_keywords_table).order_by(banned_keywords_table.c.normalized_term)
            )
            .mappings()
            .all()
        )
        state_row = conn.execute(select(bootstrap_state_table)).mappings().one()

    expected_sellers = json.loads((seed_dir / "sellers.json").read_text(encoding="utf-8"))
    expected_categories = json.loads((seed_dir / "categories.json").read_text(encoding="utf-8"))
    expected_keywords = json.loads((seed_dir / "banned_keywords.json").read_text(encoding="utf-8"))

    assert [
        {
            "id": r["id"],
            "name": r["name"],
            "trust_score": r["trust_score"],
            "verified": r["verified"],
            "note": r["note"],
        }
        for r in seller_rows
    ] == sorted(expected_sellers, key=lambda item: item["id"])

    assert [
        {
            "id": r["id"],
            "name": r["name"],
            "median_price_vnd": r["median_price_vnd"],
        }
        for r in category_rows
    ] == sorted(expected_categories, key=lambda item: item["id"])

    assert {r["term"] for r in keyword_rows} == set(expected_keywords)
    assert state_row["id"] == 1
    assert state_row["status"] == "ready"
    assert state_row["seed_checksum"] == summary.seed_checksum


def test_bootstrap_upserts_idempotently_and_never_deletes_existing_records(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    run_bootstrap(settings)

    with clean_db_engine.begin() as conn:
        # Insert extra non-seed records that must survive re-bootstrap.
        conn.execute(
            insert(sellers_table).values(
                id="s-9999",
                name="External Seller",
                trust_score=55,
                verified=True,
                note="non-seed",
            )
        )
        conn.execute(
            insert(categories_table).values(
                id="c-custom",
                name="Custom Category",
                median_price_vnd=1_000_000,
            )
        )
        conn.execute(
            insert(banned_keywords_table).values(
                normalized_term="custom banned",
                term="custom banned",
            )
        )
        # Mutate seeded rows to verify upsert restores canonical seed values.
        conn.execute(
            update(sellers_table)
            .where(sellers_table.c.id == "s-1001")
            .values(trust_score=10, verified=False)
        )
        conn.execute(
            update(categories_table)
            .where(categories_table.c.id == "c-phones")
            .values(median_price_vnd=1)
        )

    run_bootstrap(settings)

    with clean_db_engine.connect() as conn:
        seller_ids = set(conn.execute(select(sellers_table.c.id)).scalars().all())
        category_ids = set(conn.execute(select(categories_table.c.id)).scalars().all())
        keyword_terms = set(conn.execute(select(banned_keywords_table.c.term)).scalars().all())

        restored_seller = (
            conn.execute(select(sellers_table).where(sellers_table.c.id == "s-1001"))
            .mappings()
            .one()
        )
        restored_category = (
            conn.execute(select(categories_table).where(categories_table.c.id == "c-phones"))
            .mappings()
            .one()
        )

    assert "s-9999" in seller_ids
    assert len(seller_ids) == 9
    assert "c-custom" in category_ids
    assert len(category_ids) == 6
    assert "custom banned" in keyword_terms
    assert len(keyword_terms) == 7

    assert restored_seller["trust_score"] == 92
    assert restored_seller["verified"] is True
    assert restored_category["median_price_vnd"] == 6_000_000


def test_invalid_seed_aborts_before_modifying_database(
    clean_db_engine: Engine,
    database_url: str,
    alembic_ini_path: Path,
    tmp_path: Path,
) -> None:
    (tmp_path / "sellers.json").write_text("[]", encoding="utf-8")
    (tmp_path / "categories.json").write_text("[]", encoding="utf-8")
    (tmp_path / "banned_keywords.json").write_text("[]", encoding="utf-8")

    settings = _settings_for(database_url, tmp_path, alembic_ini_path)
    with pytest.raises(SeedValidationError):
        run_bootstrap(settings)

    app = create_app(settings=settings)
    with TestClient(app) as client:
        assert client.get("/livez").status_code == 200
        assert client.get("/readyz").status_code == 503


def test_seed_upsert_rolls_back_atomically_on_mid_transaction_error(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    run_migrations(database_url, alembic_ini_path)
    dataset = FilesystemSeedLoader(seed_dir).load()

    # Add a failing check constraint on banned_keywords so sellers & categories insert
    # first and banned_keywords fails within the same transaction.
    with clean_db_engine.begin() as conn:
        conn.execute(
            text(
                "ALTER TABLE banned_keywords "
                "ADD CONSTRAINT ck_test_force_failure CHECK (term <> 'replica')"
            )
        )

    store = PostgresReferenceDataStore(clean_db_engine)
    with pytest.raises(IntegrityError):
        store.upsert_reference_data(dataset)

    with clean_db_engine.connect() as conn:
        sellers_count = conn.execute(select(func.count()).select_from(sellers_table)).scalar_one()
        categories_count = conn.execute(
            select(func.count()).select_from(categories_table)
        ).scalar_one()
        keywords_count = conn.execute(
            select(func.count()).select_from(banned_keywords_table)
        ).scalar_one()
        state_count = conn.execute(
            select(func.count()).select_from(bootstrap_state_table)
        ).scalar_one()

    assert sellers_count == 0
    assert categories_count == 0
    assert keywords_count == 0
    assert state_count == 0


def test_livez_stays_200_and_readyz_returns_503_when_database_unreachable(
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    unreachable_settings = Settings(
        database_url="postgresql+psycopg://moderation:moderation@127.0.0.1:1/moderation",
        seed_dir=seed_dir,
        alembic_ini_path=alembic_ini_path,
        db_connect_timeout_seconds=1,
        readiness_statement_timeout_ms=500,
    )
    app = create_app(settings=unreachable_settings)

    with TestClient(app) as client:
        live_resp = client.get("/livez")
        ready_resp = client.get("/readyz")

    assert live_resp.status_code == 200
    assert live_resp.json() == {"status": "ok"}
    assert ready_resp.status_code == 503
    assert ready_resp.json() == {"status": "not_ready"}
