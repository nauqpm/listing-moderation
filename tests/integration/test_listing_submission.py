import json
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, Text, bindparam, cast, func, insert, select, text, update
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.exc import DataError, IntegrityError, OperationalError

from listing_moderation.adapters.inbound.cli.bootstrap import run_bootstrap
from listing_moderation.adapters.inbound.http.app import create_app
from listing_moderation.adapters.outbound.postgres.engine import create_db_engine
from listing_moderation.adapters.outbound.postgres.listings import (
    PostgresListingSubmissionTransaction,
    PostgresListingSubmissionUnitOfWork,
    get_listing_by_id,
    try_insert_pending_listing,
)
from listing_moderation.adapters.outbound.postgres.schema import listings_table
from listing_moderation.application.health import HealthService
from listing_moderation.application.submissions import (
    DatabaseUnavailableError,
    IdempotencyConflictError,
    ListingSubmissionService,
    SubmissionOutcome,
    SubmitListingCommand,
    SubmitListingResult,
)
from listing_moderation.config import Settings
from listing_moderation.domain.listings import (
    AutomatedOutcome,
    HumanOutcome,
    ListingStatus,
    normalize_duplicate_text,
)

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


def _bootstrapped_app(
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
):
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    run_bootstrap(settings)
    return create_app(settings=settings)


def _listing_json_bytes(**overrides: object) -> bytes:
    payload: dict[str, object] = {
        "seller_id": "s-1001",
        "category_id": "c-phones",
        "title": "  Đie\u0302\u0323n   Thoa\u0323i iPhone 15  ",
        "description": "Máy\tđẹp\n99%",
        "price_vnd": 6_000_000,
    }
    payload.update(overrides)
    return json.dumps(payload, ensure_ascii=False).encode("utf-8")


def _count_listings(engine: Engine) -> int:
    with engine.connect() as conn:
        return int(conn.execute(select(func.count()).select_from(listings_table)).scalar_one())


def _assert_error(resp, *, status_code: int, code: str) -> None:
    assert resp.status_code == status_code
    body = resp.json()
    assert set(body.keys()) == {"error"}
    assert set(body["error"].keys()) == {"code", "message"}
    assert body["error"]["code"] == code


# ---------------------------------------------------------------------------
# 1. Submission and HTTP behavior
# ---------------------------------------------------------------------------


def test_valid_submission_creates_pending_listing_without_inline_moderation(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    # Include a banned keyword ("replica"), trusted seller (s-1001), and anomalous price
    # to confirm no R1..R5 moderation runs inline during submission.
    title = "  Replica  Đie\u0302\u0323n   Thoa\u0323i  "
    description = "Hàng\tđẹp\n99%"
    body = _listing_json_bytes(
        seller_id="s-1001",
        category_id="c-phones",
        title=title,
        description=description,
        price_vnd=999_999_999,
        extra_meta={"source": "ios"},
    )

    with TestClient(app) as client:
        resp = client.post(
            "/v1/listings",
            content=body,
            headers={"Content-Type": "application/json", "Idempotency-Key": "Sub-Key-01"},
        )

    assert resp.status_code == 202
    data = resp.json()
    assert set(data.keys()) == {"id", "status"}
    assert data["status"] == "pending"
    listing_id = UUID(data["id"])

    with clean_db_engine.connect() as conn:
        record = get_listing_by_id(conn, listing_id)

    assert record is not None
    assert record.id == listing_id
    assert record.seller_id == "s-1001"
    assert record.category_id == "c-phones"
    assert record.title == title
    assert record.description == description
    assert record.normalized_title == normalize_duplicate_text(title)
    assert record.normalized_description == normalize_duplicate_text(description)
    assert record.price_vnd == 999_999_999
    assert record.status is ListingStatus.PENDING
    assert record.created_at is not None
    assert record.idempotency_key == "Sub-Key-01"
    assert record.submission_payload is not None
    assert record.submission_payload["extra_meta"] == {"source": "ios"}
    assert record.automated_outcome is None
    assert record.automated_reasons is None
    assert record.automated_decided_at is None
    assert record.human_outcome is None
    assert record.human_reasons is None
    assert record.human_decided_at is None
    assert record.published_at is None
    assert record.expired_at is None
    assert record.failure_count == 0
    assert record.next_attempt_at is None
    assert record.last_error_code is None
    assert record.last_failed_at is None
    assert record.processing_blocked_at is None
    assert record.retry_generation == 0
    assert _count_listings(clean_db_engine) == 1


def test_unkeyed_and_distinct_keyed_submissions_create_independent_listings(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    body = _listing_json_bytes()

    with TestClient(app) as client:
        r1 = client.post("/v1/listings", content=body)
        r2 = client.post("/v1/listings", content=body)
        r3 = client.post("/v1/listings", content=body, headers={"Idempotency-Key": "key-a"})
        r4 = client.post("/v1/listings", content=body, headers={"Idempotency-Key": "key-A"})

    assert [r.status_code for r in (r1, r2, r3, r4)] == [202, 202, 202, 202]
    ids = [UUID(r.json()["id"]) for r in (r1, r2, r3, r4)]
    assert len(set(ids)) == 4
    assert _count_listings(clean_db_engine) == 4

    with clean_db_engine.connect() as conn:
        unkeyed_1 = get_listing_by_id(conn, ids[0])
        unkeyed_2 = get_listing_by_id(conn, ids[1])
        keyed_lower = get_listing_by_id(conn, ids[2])
        keyed_upper = get_listing_by_id(conn, ids[3])

    assert unkeyed_1 is not None and unkeyed_1.idempotency_key is None
    assert unkeyed_1.submission_payload is None
    assert unkeyed_2 is not None and unkeyed_2.submission_payload is None
    assert keyed_lower is not None and keyed_lower.idempotency_key == "key-a"
    assert keyed_upper is not None and keyed_upper.idempotency_key == "key-A"


def test_unknown_and_empty_references_return_422_and_do_not_reserve_key(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    key = "reusable-after-failure"

    with TestClient(app) as client:
        unknown_seller = client.post(
            "/v1/listings",
            content=_listing_json_bytes(seller_id="s-does-not-exist"),
            headers={"Idempotency-Key": key},
        )
        _assert_error(unknown_seller, status_code=422, code="unknown_seller")

        empty_seller = client.post(
            "/v1/listings",
            content=_listing_json_bytes(seller_id=""),
            headers={"Idempotency-Key": key},
        )
        _assert_error(empty_seller, status_code=422, code="unknown_seller")

        unknown_category = client.post(
            "/v1/listings",
            content=_listing_json_bytes(category_id="c-does-not-exist"),
            headers={"Idempotency-Key": key},
        )
        _assert_error(unknown_category, status_code=422, code="unknown_category")

        empty_category = client.post(
            "/v1/listings",
            content=_listing_json_bytes(category_id=""),
            headers={"Idempotency-Key": key},
        )
        _assert_error(empty_category, status_code=422, code="unknown_category")

        malformed = client.post(
            "/v1/listings",
            content=b'{"seller_id": "s-1001", "price_vnd": 1.5}',
            headers={"Idempotency-Key": key},
        )
        _assert_error(malformed, status_code=400, code="invalid_request")

        assert _count_listings(clean_db_engine) == 0

        # Corrected request with the same key succeeds with 202.
        fixed = client.post(
            "/v1/listings",
            content=_listing_json_bytes(),
            headers={"Idempotency-Key": key},
        )
        assert fixed.status_code == 202
        assert fixed.json()["status"] == "pending"

    assert _count_listings(clean_db_engine) == 1


def test_m21_oversized_and_invalid_header_behavior_preserved_on_real_endpoint(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    oversized = b'{"x":"' + (b"a" * (1024 * 1024)) + b'"}'

    with TestClient(app) as client:
        r_413 = client.post("/v1/listings", content=oversized)
        _assert_error(r_413, status_code=413, code="payload_too_large")

        r_bad_key = client.post(
            "/v1/listings",
            content=_listing_json_bytes(),
            headers={"Idempotency-Key": "bad key with spaces"},
        )
        _assert_error(r_bad_key, status_code=400, code="invalid_idempotency_key")

    assert _count_listings(clean_db_engine) == 0


def test_pre_commit_failure_rolls_back_never_returns_202_and_does_not_reserve_key(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    """A confirmed pre-commit failure rolls back, returns 503, and does not reserve the key."""
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    run_bootstrap(settings)
    engine = create_db_engine(database_url, connect_timeout_seconds=3)
    fail_once = {"should_fail": True}

    class _CommitFailingUoW(PostgresListingSubmissionUnitOfWork):
        @contextmanager
        def transaction(self):
            try:
                with self._engine.connect() as conn, conn.begin():
                    yield PostgresListingSubmissionTransaction(conn)
                    if fail_once["should_fail"]:
                        fail_once["should_fail"] = False
                        raise OperationalError("COMMIT", {}, Exception("simulated commit drop"))
            except OperationalError as exc:
                raise DatabaseUnavailableError() from exc

    class _Ready:
        def is_ready(self) -> bool:
            return True

    app = create_app(
        health_service=HealthService(_Ready()),
        submission_service=ListingSubmissionService(_CommitFailingUoW(engine)),
    )
    body = _listing_json_bytes()
    key = "commit-fail-key"

    try:
        with TestClient(app) as client:
            failed = client.post("/v1/listings", content=body, headers={"Idempotency-Key": key})
            _assert_error(failed, status_code=503, code="service_unavailable")
            assert _count_listings(clean_db_engine) == 0

            retried = client.post("/v1/listings", content=body, headers={"Idempotency-Key": key})
            assert retried.status_code == 202
            assert retried.json()["status"] == "pending"
            assert _count_listings(clean_db_engine) == 1
    finally:
        engine.dispose()


# ---------------------------------------------------------------------------
# 2. PostgreSQL JSONB equality and representability
# ---------------------------------------------------------------------------


def test_jsonb_equality_semantics_on_real_postgres_17(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)

    base_raw = (
        b'{\n'
        b'  "seller_id": "s-1001",\n'
        b'  "category_id": "c-phones",\n'
        b'  "title": "iPhone 15",\n'
        b'  "description": "Clean",\n'
        b'  "price_vnd": 6000000,\n'
        b'  "extra_num": 1,\n'
        b'  "extra_big": 9007199254740993,\n'
        b'  "extra_precise": 12345678901234567890123456789012345,\n'
        b'  "extra_arr": [1, 2],\n'
        b'  "extra_str": "a\xf0\x9f\x98\x80",\n'
        b'  "extra_flag": true,\n'
        b'  "extra_null": null\n'
        b'}'
    )

    # Semantically equal in PostgreSQL JSONB:
    # different key order, whitespace, 1 -> 1.0, escaped "\u0061\uD83D\uDE00" == "a😀"
    equal_raw = (
        b'{"extra_null":null,"extra_flag":true,"extra_str":"\\u0061\\uD83D\\uDE00",'
        b'"extra_arr":[1,2],"extra_precise":12345678901234567890123456789012345,'
        b'"extra_big":9007199254740993,"extra_num":1.0,"price_vnd":6000000,'
        b'"description":"Clean","title":"iPhone 15","category_id":"c-phones","seller_id":"s-1001"}'
    )

    # Distinct variants that MUST conflict (409):
    conflicts: list[bytes] = [
        # Unknown field value changed
        equal_raw.replace(b'"extra_num":1.0', b'"extra_num":2'),
        # Unknown field removed
        equal_raw.replace(b'"extra_null":null,', b""),
        # Array ordering changed
        equal_raw.replace(b'"extra_arr":[1,2]', b'"extra_arr":[2,1]'),
        # Type distinction: number vs string
        equal_raw.replace(b'"extra_num":1.0', b'"extra_num":"1"'),
        # Type distinction: bool vs number
        equal_raw.replace(b'"extra_flag":true', b'"extra_flag":1'),
        # Type distinction: null vs false
        equal_raw.replace(b'"extra_null":null', b'"extra_null":false'),
        # Large integer precision preserved (9007199254740993 != 9007199254740992)
        equal_raw.replace(b"9007199254740993", b"9007199254740992"),
        equal_raw.replace(
            b"12345678901234567890123456789012345",
            b"12345678901234567890123456789012346",
        ),
    ]

    with TestClient(app) as client:
        first = client.post(
            "/v1/listings",
            content=base_raw,
            headers={"Idempotency-Key": "jsonb-eq-key"},
        )
        assert first.status_code == 202
        listing_id = first.json()["id"]

        replay = client.post(
            "/v1/listings",
            content=equal_raw,
            headers={"Idempotency-Key": "jsonb-eq-key"},
        )
        assert replay.status_code == 200
        assert replay.json() == {"id": listing_id, "status": "pending"}

        for variant in conflicts:
            conflict = client.post(
                "/v1/listings",
                content=variant,
                headers={"Idempotency-Key": "jsonb-eq-key"},
            )
            _assert_error(conflict, status_code=409, code="idempotency_conflict")

        # Distinct Unicode normalization forms (NFC vs NFD) must NOT be normalized for idempotency.
        nfc_body = _listing_json_bytes(title="điện thoại")
        nfd_body = _listing_json_bytes(title="đie\u0302\u0323n thoa\u0323i")
        r_nfc = client.post(
            "/v1/listings", content=nfc_body, headers={"Idempotency-Key": "unicode-key"}
        )
        assert r_nfc.status_code == 202
        r_nfd = client.post(
            "/v1/listings", content=nfd_body, headers={"Idempotency-Key": "unicode-key"}
        )
        _assert_error(r_nfd, status_code=409, code="idempotency_conflict")


def test_pg_unrepresentable_jsonb_returns_400_for_keyed_and_unkeyed_and_hides_params(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    # Valid RFC 8259 JSON, but overflows PostgreSQL numeric format when cast to JSONB.
    unrepresentable = (
        b'{"seller_id":"s-1001","category_id":"c-phones","title":"Phone",'
        b'"description":"SECRET_RAW_PAYLOAD","price_vnd":1000,"overflow":1e1000000}'
    )

    with TestClient(app) as client:
        unkeyed_resp = client.post("/v1/listings", content=unrepresentable)
        _assert_error(unkeyed_resp, status_code=400, code="invalid_request")
        assert "SECRET_RAW_PAYLOAD" not in unkeyed_resp.text

        keyed_resp = client.post(
            "/v1/listings",
            content=unrepresentable,
            headers={"Idempotency-Key": "SECRET-KEY-JSONB"},
        )
        _assert_error(keyed_resp, status_code=400, code="invalid_request")
        assert "SECRET_RAW_PAYLOAD" not in keyed_resp.text
        assert "SECRET-KEY-JSONB" not in keyed_resp.text

        assert _count_listings(clean_db_engine) == 0

        # Key was NOT reserved by the 400 JSONB failure.
        retried = client.post(
            "/v1/listings",
            content=_listing_json_bytes(),
            headers={"Idempotency-Key": "SECRET-KEY-JSONB"},
        )
        assert retried.status_code == 202

    # Verify SQLAlchemy engine hides bound parameters in DataError exception messages.
    engine = create_db_engine(database_url, connect_timeout_seconds=3)
    try:
        with pytest.raises(DataError) as exc_info, engine.begin() as conn:
            conn.execute(
                select(cast(bindparam("raw_json", unrepresentable.decode(), type_=Text), JSONB))
            )
        assert "SECRET_RAW_PAYLOAD" not in str(exc_info.value)
        assert "hide_parameters=True" in str(exc_info.value)
    finally:
        engine.dispose()


def test_database_outage_returns_503_and_unmigrated_schema_returns_500_not_400(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    # 1. Unreachable DB -> 503 service_unavailable (never 400)
    unreachable_app = create_app(
        settings=Settings(
            database_url="postgresql+psycopg://moderation:moderation@127.0.0.1:1/moderation",
            seed_dir=seed_dir,
            alembic_ini_path=alembic_ini_path,
            db_connect_timeout_seconds=1,
            readiness_statement_timeout_ms=500,
        )
    )
    with TestClient(unreachable_app) as client:
        resp_503 = client.post("/v1/listings", content=_listing_json_bytes())
    _assert_error(resp_503, status_code=503, code="service_unavailable")

    # 2. Empty unmigrated DB (missing listings/sellers tables -> ProgrammingError) -> 500
    unmigrated_app = create_app(settings=_settings_for(database_url, seed_dir, alembic_ini_path))
    with TestClient(unmigrated_app, raise_server_exceptions=False) as client:
        resp_500 = client.post("/v1/listings", content=_listing_json_bytes())
    _assert_error(resp_500, status_code=500, code="internal_error")


# ---------------------------------------------------------------------------
# 3. Replay lifecycle preservation & concurrency tests (independent PG connections)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("target_status", [ListingStatus.PUBLISHED, ListingStatus.EXPIRED])
def test_replay_preserves_published_and_expired_state_and_metadata(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
    target_status: ListingStatus,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    body = _listing_json_bytes()
    key = f"lifecycle-{target_status.value}"

    with TestClient(app) as client:
        created = client.post("/v1/listings", content=body, headers={"Idempotency-Key": key})
        assert created.status_code == 202
        listing_id = UUID(created.json()["id"])

        t1 = datetime(2026, 2, 1, 10, 0, 0, tzinfo=UTC)
        t2 = datetime(2026, 2, 1, 10, 5, 0, tzinfo=UTC)
        t3 = datetime(2026, 2, 2, 10, 5, 0, tzinfo=UTC)
        with clean_db_engine.begin() as conn:
            conn.execute(
                update(listings_table)
                .where(listings_table.c.id == listing_id)
                .values(
                    status=target_status.value,
                    automated_outcome=AutomatedOutcome.ESCALATED.value,
                    automated_reasons=[{"rule_id": "R5", "message": "Unverified"}],
                    automated_decided_at=t1,
                    human_outcome=HumanOutcome.APPROVED.value,
                    human_reasons=[
                        {
                            "rule_id": "HUMAN",
                            "message": "Approved",
                            "detail": {"moderator_id": "m-1"},
                        }
                    ],
                    human_decided_at=t2,
                    published_at=t2,
                    expired_at=t3 if target_status is ListingStatus.EXPIRED else None,
                    failure_count=2,
                    retry_generation=3,
                )
            )
            before = get_listing_by_id(conn, listing_id)

        replay = client.post("/v1/listings", content=body, headers={"Idempotency-Key": key})
        assert replay.status_code == 200
        assert replay.json() == {"id": str(listing_id), "status": target_status.value}

        # Different payload still conflicts even on terminal/expired listings.
        conflict = client.post(
            "/v1/listings",
            content=_listing_json_bytes(price_vnd=123),
            headers={"Idempotency-Key": key},
        )
        _assert_error(conflict, status_code=409, code="idempotency_conflict")

    with clean_db_engine.connect() as conn:
        after = get_listing_by_id(conn, listing_id)

    assert before is not None and after == before


def test_committed_submission_with_lost_response_replays_safely(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    body = _listing_json_bytes()
    key = "lost-response-key"

    with TestClient(app) as client:
        # First call commits 202, caller simulates losing the response and retrying.
        first = client.post("/v1/listings", content=body, headers={"Idempotency-Key": key})
        assert first.status_code == 202
        original_id = first.json()["id"]

        retry = client.post("/v1/listings", content=body, headers={"Idempotency-Key": key})
        assert retry.status_code == 200
        assert retry.json() == {"id": original_id, "status": "pending"}

    assert _count_listings(clean_db_engine) == 1


def test_concurrent_equal_submissions_race_into_on_conflict_and_resolve_via_fresh_select(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    """Force two independent PG transactions past initial SELECT so both race on INSERT."""
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    run_bootstrap(settings)
    engine = create_db_engine(database_url, connect_timeout_seconds=3)
    barrier = threading.Barrier(2, timeout=10)
    lookup_counts: list[int] = []
    lock = threading.Lock()

    class _BarrierTx(PostgresListingSubmissionTransaction):
        def __init__(self, conn) -> None:
            super().__init__(conn)
            self.lookups = 0

        def find_idempotency_match(self, *, idempotency_key: str, raw_json: str):
            self.lookups += 1
            result = super().find_idempotency_match(
                idempotency_key=idempotency_key, raw_json=raw_json
            )
            if self.lookups == 1:
                # Synchronize both transactions right after both see None.
                barrier.wait()
            return result

    class _BarrierUoW(PostgresListingSubmissionUnitOfWork):
        @contextmanager
        def transaction(self):
            with self._engine.connect() as conn, conn.begin():
                tx = _BarrierTx(conn)
                try:
                    yield tx
                finally:
                    with lock:
                        lookup_counts.append(tx.lookups)

    service = ListingSubmissionService(_BarrierUoW(engine))
    raw_text = _listing_json_bytes().decode("utf-8")
    cmd = SubmitListingCommand(
        seller_id="s-1001",
        category_id="c-phones",
        title="  Đie\u0302\u0323n   Thoa\u0323i iPhone 15  ",
        description="Máy\tđẹp\n99%",
        price_vnd=6_000_000,
        raw_json=raw_text,
        idempotency_key="concurrent-equal-key",
    )

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(service.submit, cmd)
            f2 = pool.submit(service.submit, cmd)
            r1: SubmitListingResult = f1.result(timeout=15)
            r2: SubmitListingResult = f2.result(timeout=15)
    finally:
        engine.dispose()

    outcomes = {r1.outcome, r2.outcome}
    assert outcomes == {SubmissionOutcome.CREATED, SubmissionOutcome.REPLAYED}
    assert r1.listing_id == r2.listing_id
    assert r1.status is ListingStatus.PENDING
    assert r2.status is ListingStatus.PENDING
    # Winner did 1 lookup; loser did 2 lookups (initial + fresh conflict-resolution SELECT).
    assert sorted(lookup_counts) == [1, 2]
    assert _count_listings(clean_db_engine) == 1


def test_concurrent_different_valid_submissions_produce_one_202_and_one_409(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    """Force two independent PG transactions with different valid payloads to race on INSERT."""
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    run_bootstrap(settings)
    engine = create_db_engine(database_url, connect_timeout_seconds=3)
    barrier = threading.Barrier(2, timeout=10)

    class _BarrierTx(PostgresListingSubmissionTransaction):
        def __init__(self, conn) -> None:
            super().__init__(conn)
            self._first = True

        def find_idempotency_match(self, *, idempotency_key: str, raw_json: str):
            result = super().find_idempotency_match(
                idempotency_key=idempotency_key, raw_json=raw_json
            )
            if self._first:
                self._first = False
                barrier.wait()
            return result

    class _BarrierUoW(PostgresListingSubmissionUnitOfWork):
        @contextmanager
        def transaction(self):
            with self._engine.connect() as conn, conn.begin():
                yield _BarrierTx(conn)

    service = ListingSubmissionService(_BarrierUoW(engine))
    cmd_a = SubmitListingCommand(
        seller_id="s-1001",
        category_id="c-phones",
        title="Phone A",
        description="",
        price_vnd=5_000_000,
        raw_json=_listing_json_bytes(title="Phone A", description="", price_vnd=5_000_000).decode(),
        idempotency_key="concurrent-diff-key",
    )
    cmd_b = SubmitListingCommand(
        seller_id="s-1001",
        category_id="c-phones",
        title="Phone B",
        description="",
        price_vnd=7_000_000,
        raw_json=_listing_json_bytes(title="Phone B", description="", price_vnd=7_000_000).decode(),
        idempotency_key="concurrent-diff-key",
    )

    def _run(cmd: SubmitListingCommand) -> tuple[str, UUID | None]:
        try:
            res = service.submit(cmd)
            return (res.outcome.value, res.listing_id)
        except IdempotencyConflictError:
            return ("conflict", None)

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            res_a = pool.submit(_run, cmd_a)
            res_b = pool.submit(_run, cmd_b)
            results = [res_a.result(timeout=15), res_b.result(timeout=15)]
    finally:
        engine.dispose()

    statuses = sorted(kind for kind, _ in results)
    assert statuses == ["conflict", "created"]
    winner_id = next(lid for kind, lid in results if kind == "created")
    assert winner_id is not None
    assert _count_listings(clean_db_engine) == 1

    with clean_db_engine.connect() as conn:
        persisted = get_listing_by_id(conn, winner_id)
    assert persisted is not None
    assert persisted.title in {"Phone A", "Phone B"}
    assert persisted.status is ListingStatus.PENDING


def test_concurrent_rollback_allows_waiting_submission_to_claim_key(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    """Tx A inserts key and holds uncommitted lock; Tx B waits, then wins after Tx A rolls back."""
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    run_bootstrap(settings)
    engine = create_db_engine(database_url, connect_timeout_seconds=3)
    key = "concurrent-rollback-key"

    tx_a_inserted = threading.Event()
    tx_b_entered_insert = threading.Event()
    release_tx_a_rollback = threading.Event()

    def _tx_a_insert_and_rollback() -> None:
        raw_a = _listing_json_bytes(title="Rolled Back Listing").decode("utf-8")
        with engine.connect() as conn:
            trans = conn.begin()
            try:
                inserted = try_insert_pending_listing(
                    conn,
                    listing_id=uuid4(),
                    seller_id="s-1001",
                    category_id="c-phones",
                    title="Rolled Back Listing",
                    description="Will roll back",
                    price_vnd=1_000_000,
                    idempotency_key=key,
                    raw_json=raw_a,
                )
                assert inserted is not None
                tx_a_inserted.set()
                assert release_tx_a_rollback.wait(timeout=10)
            finally:
                trans.rollback()

    class _SignalingTx(PostgresListingSubmissionTransaction):
        def try_insert_pending_listing(self, **kwargs):
            tx_b_entered_insert.set()
            return super().try_insert_pending_listing(**kwargs)

    class _SignalingUoW(PostgresListingSubmissionUnitOfWork):
        @contextmanager
        def transaction(self):
            with self._engine.connect() as conn, conn.begin():
                yield _SignalingTx(conn)

    service = ListingSubmissionService(_SignalingUoW(engine))
    raw_b = _listing_json_bytes(title="Winner After Rollback").decode("utf-8")
    cmd_b = SubmitListingCommand(
        seller_id="s-1001",
        category_id="c-phones",
        title="Winner After Rollback",
        description="Committed",
        price_vnd=2_000_000,
        raw_json=raw_b,
        idempotency_key=key,
    )

    try:
        thread_a = threading.Thread(target=_tx_a_insert_and_rollback)
        thread_a.start()
        assert tx_a_inserted.wait(timeout=10)

        with ThreadPoolExecutor(max_workers=1) as pool:
            future_b = pool.submit(service.submit, cmd_b)
            assert tx_b_entered_insert.wait(timeout=10)
            # Release Tx A to roll back so Tx B unblocks from unique-index lock and wins.
            release_tx_a_rollback.set()
            result_b = future_b.result(timeout=15)

        thread_a.join(timeout=10)
        assert not thread_a.is_alive()
    finally:
        engine.dispose()

    assert result_b.outcome is SubmissionOutcome.CREATED
    assert result_b.status is ListingStatus.PENDING
    assert _count_listings(clean_db_engine) == 1

    with clean_db_engine.connect() as conn:
        persisted = get_listing_by_id(conn, result_b.listing_id)
    assert persisted is not None
    assert persisted.title == "Winner After Rollback"
    assert persisted.idempotency_key == key


def test_http_parallel_submissions_with_same_key_return_one_202_and_replays_or_conflicts(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    """Exercise concurrent HTTP requests through FastAPI + real PostgreSQL 17."""
    app = _bootstrapped_app(database_url, seed_dir, alembic_ini_path)
    equal_body = _listing_json_bytes(title="Parallel Equal")

    with TestClient(app) as client:
        start_equal = threading.Barrier(4, timeout=10)

        def _post_equal() -> tuple[int, dict[str, object]]:
            start_equal.wait()
            resp = client.post(
                "/v1/listings",
                content=equal_body,
                headers={"Idempotency-Key": "http-parallel-equal"},
            )
            return resp.status_code, resp.json()

        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = [pool.submit(_post_equal) for _ in range(4)]
            equal_results = [f.result(timeout=20) for f in futures]

        statuses = sorted(code for code, _ in equal_results)
        assert statuses == [200, 200, 200, 202]
        returned_ids = {payload["id"] for _, payload in equal_results}
        assert len(returned_ids) == 1

        start_diff = threading.Barrier(2, timeout=10)

        def _post_diff(price: int) -> tuple[int, dict[str, object]]:
            start_diff.wait()
            resp = client.post(
                "/v1/listings",
                content=_listing_json_bytes(price_vnd=price),
                headers={"Idempotency-Key": "http-parallel-diff"},
            )
            return resp.status_code, resp.json()

        with ThreadPoolExecutor(max_workers=2) as pool:
            diff_results = [
                f.result(timeout=20)
                for f in (pool.submit(_post_diff, 1_000_000), pool.submit(_post_diff, 2_000_000))
            ]

        assert sorted(code for code, _ in diff_results) == [202, 409]
        conflict_payload = next(payload for code, payload in diff_results if code == 409)
        assert conflict_payload["error"]["code"] == "idempotency_conflict"

    assert _count_listings(clean_db_engine) == 2


# ---------------------------------------------------------------------------
# 4. Ambiguous commit outcome, timeout bounds, and log hygiene regressions
# ---------------------------------------------------------------------------


def test_ambiguous_commit_drop_safe_for_keyed_retry_and_duplicates_unkeyed(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    """When connection drops AFTER PostgreSQL commits, outcome is unknown (503).

    - Keyed retry safely replays the already-committed listing with 200 (1 row).
    - Unkeyed retry creates a second independent listing (2 rows).
    """
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    run_bootstrap(settings)
    engine = create_db_engine(database_url, connect_timeout_seconds=3)
    drop_next = {"flag": False}

    class _PostCommitDropUoW(PostgresListingSubmissionUnitOfWork):
        @contextmanager
        def transaction(self):
            try:
                with self._engine.connect() as conn, conn.begin():
                    yield PostgresListingSubmissionTransaction(conn)
                # Transaction has already COMMITTED on PostgreSQL; now simulate a dropped ack.
                if drop_next["flag"]:
                    drop_next["flag"] = False
                    raise OperationalError("COMMIT", {}, Exception("connection lost after commit"))
            except OperationalError as exc:
                raise DatabaseUnavailableError() from exc

    class _Ready:
        def is_ready(self) -> bool:
            return True

    app = create_app(
        health_service=HealthService(_Ready()),
        submission_service=ListingSubmissionService(_PostCommitDropUoW(engine)),
    )

    try:
        with TestClient(app) as client:
            # 1. Keyed submission: PostgreSQL committed, client received 503.
            drop_next["flag"] = True
            keyed_first = client.post(
                "/v1/listings",
                content=_listing_json_bytes(title="Keyed Post-Commit Drop"),
                headers={"Idempotency-Key": "post-commit-key"},
            )
            _assert_error(keyed_first, status_code=503, code="service_unavailable")
            assert _count_listings(clean_db_engine) == 1

            # Retrying the keyed request safely returns 200 for the already-committed row.
            keyed_retry = client.post(
                "/v1/listings",
                content=_listing_json_bytes(title="Keyed Post-Commit Drop"),
                headers={"Idempotency-Key": "post-commit-key"},
            )
            assert keyed_retry.status_code == 200
            assert keyed_retry.json()["status"] == "pending"
            assert _count_listings(clean_db_engine) == 1

            # 2. Unkeyed submission: PostgreSQL committed, client received 503; retry duplicates.
            drop_next["flag"] = True
            unkeyed_first = client.post(
                "/v1/listings",
                content=_listing_json_bytes(title="Unkeyed Post-Commit Drop"),
            )
            _assert_error(unkeyed_first, status_code=503, code="service_unavailable")
            assert _count_listings(clean_db_engine) == 2

            unkeyed_retry = client.post(
                "/v1/listings",
                content=_listing_json_bytes(title="Unkeyed Post-Commit Drop"),
            )
            assert unkeyed_retry.status_code == 202
            assert _count_listings(clean_db_engine) == 3
    finally:
        engine.dispose()


def test_db_engine_applies_timeout_bounds_and_maps_lock_timeout_to_503(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
) -> None:
    """Verify PG session timeout bounds and fast 503 on lock_timeout (55P03)."""
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    run_bootstrap(settings)

    default_engine = create_db_engine(database_url)
    try:
        assert default_engine.pool._timeout == 5
        with default_engine.connect() as conn:
            isolation = conn.execute(text("SHOW transaction_isolation")).scalar_one()
            lock_timeout = conn.execute(text("SHOW lock_timeout")).scalar_one()
            stmt_timeout = conn.execute(text("SHOW statement_timeout")).scalar_one()
            idle_timeout = conn.execute(
                text("SHOW idle_in_transaction_session_timeout")
            ).scalar_one()
        assert isolation == "read committed"
        assert lock_timeout == "2s"
        assert stmt_timeout == "5s"
        assert idle_timeout == "15s"
    finally:
        default_engine.dispose()

    # Exercise real lock_timeout (55P03) on INSERT ... ON CONFLICT DO NOTHING.
    short_lock_engine = create_db_engine(database_url, lock_timeout_ms=150)
    holder_engine = create_db_engine(database_url)
    key = "lock-timeout-key"
    holder_locked = threading.Event()
    release_holder = threading.Event()

    def _hold_uncommitted_key() -> None:
        with holder_engine.connect() as conn:
            trans = conn.begin()
            try:
                try_insert_pending_listing(
                    conn,
                    listing_id=uuid4(),
                    seller_id="s-1001",
                    category_id="c-phones",
                    title="Lock Holder",
                    description="",
                    price_vnd=1_000_000,
                    idempotency_key=key,
                    raw_json=_listing_json_bytes(title="Lock Holder").decode("utf-8"),
                )
                holder_locked.set()
                release_holder.wait(timeout=5)
            finally:
                trans.rollback()

    class _Ready:
        def is_ready(self) -> bool:
            return True

    app = create_app(
        health_service=HealthService(_Ready()),
        submission_service=ListingSubmissionService(
            PostgresListingSubmissionUnitOfWork(short_lock_engine)
        ),
    )

    try:
        holder_thread = threading.Thread(target=_hold_uncommitted_key)
        holder_thread.start()
        assert holder_locked.wait(timeout=5)

        with TestClient(app) as client:
            resp = client.post(
                "/v1/listings",
                content=_listing_json_bytes(title="Blocked Waiter"),
                headers={"Idempotency-Key": key},
            )
        _assert_error(resp, status_code=503, code="service_unavailable")

        release_holder.set()
        holder_thread.join(timeout=5)
    finally:
        short_lock_engine.dispose()
        holder_engine.dispose()


def test_routine_logs_never_expose_raw_body_keys_or_driver_details(
    clean_db_engine: Engine,
    database_url: str,
    seed_dir: Path,
    alembic_ini_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Confirm PostgreSQL driver DETAIL/CONTEXT can leak even with hide_parameters=True,
    and verify our submission UoW + HTTP handlers scrub all routine logs and responses.
    """
    settings = _settings_for(database_url, seed_dir, alembic_ini_path)
    run_bootstrap(settings)
    secret_body = "SECRET_BODY_VALUE_98765"
    secret_key = "SECRET-KEY-VALUE-98765"

    # Prove why hide_parameters=True alone is insufficient: PG DETAIL still echoes key values.
    raw_engine = create_db_engine(database_url)
    try:
        with raw_engine.begin() as conn:
            try_insert_pending_listing(
                conn,
                listing_id=uuid4(),
                seller_id="s-1001",
                category_id="c-phones",
                title="Seeded",
                description=secret_body,
                price_vnd=1000,
                idempotency_key=secret_key,
                raw_json=_listing_json_bytes(description=secret_body).decode("utf-8"),
            )
        with pytest.raises(IntegrityError) as raw_exc, raw_engine.begin() as conn:
            conn.execute(
                insert(listings_table).values(
                    id=uuid4(),
                    seller_id="s-1001",
                    category_id="c-phones",
                    title="Dup",
                    description=secret_body,
                    price_vnd=1000,
                    status="pending",
                    idempotency_key=secret_key,
                    submission_payload={"a": 1},
                    normalized_title="dup",
                    normalized_description=secret_body.lower(),
                )
            )
        # PostgreSQL's own DETAIL contains the key even when SQLAlchemy hides bound parameters.
        assert "hide_parameters=True" in str(raw_exc.value)
        assert secret_key in str(raw_exc.value)
    finally:
        raw_engine.dispose()

    # Now exercise HTTP paths (400 JSONB, 409 conflict, 422 unknown, 503 outage, 500 unexpected DB)
    # and assert NO secret body, key, or PG DETAIL/CONTEXT appears in routine logs or responses.
    caplog.set_level("DEBUG")
    app = create_app(settings=settings)
    unrepresentable = (
        f'{{"seller_id":"s-1001","category_id":"c-phones","title":"Phone",'
        f'"description":"{secret_body}","price_vnd":1000,"overflow":1e1000000}}'
    ).encode()

    fresh_key_422 = "SECRET-KEY-FRESH-422"
    with TestClient(app) as client:
        r400 = client.post(
            "/v1/listings", content=unrepresentable, headers={"Idempotency-Key": secret_key}
        )
        r409 = client.post(
            "/v1/listings",
            content=_listing_json_bytes(description=secret_body, price_vnd=999),
            headers={"Idempotency-Key": secret_key},
        )
        r422 = client.post(
            "/v1/listings",
            content=_listing_json_bytes(seller_id="s-missing", description=secret_body),
            headers={"Idempotency-Key": fresh_key_422},
        )

    _assert_error(r400, status_code=400, code="invalid_request")
    _assert_error(r409, status_code=409, code="idempotency_conflict")
    _assert_error(r422, status_code=422, code="unknown_seller")

    # Force unexpected non-transient DB error (500) via dropped table on a fresh DB.
    with clean_db_engine.begin() as conn:
        conn.execute(text("DROP TABLE listings"))
    with TestClient(app) as client:
        r500 = client.post(
            "/v1/listings",
            content=_listing_json_bytes(description=secret_body),
            headers={"Idempotency-Key": secret_key},
        )
    _assert_error(r500, status_code=500, code="internal_error")

    combined_logs = "\n".join(record.getMessage() for record in caplog.records)
    for forbidden in (secret_body, secret_key, fresh_key_422, "DETAIL:", "CONTEXT:"):
        assert forbidden not in combined_logs
        for resp in (r400, r409, r422, r500):
            assert forbidden not in resp.text
