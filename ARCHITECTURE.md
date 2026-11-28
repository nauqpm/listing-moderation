# Listing Moderation Service

A submission commits a pending listing and returns immediately. PostgreSQL holds both the public listing state and the state workers need to resume processing. The two decisions that shape the system are to use the listing itself as the work item and to serialize approval by seller.

## Runtime and ownership

| Role | Responsibility | Status |
| --- | --- | --- |
| Bootstrap | Validate the seed, run Alembic, then atomically upsert reference data and write the readiness marker | Implemented |
| API | FastAPI transport for health, submission, reads, and human decisions | Health, M2.1 HTTP parsing/validation/schemas/errors, M2.2 `POST /v1/listings` submission & idempotency, and M2.3 `GET /v1/listings` & `GET /v1/listings/{id}` query endpoints implemented. Human-decision endpoint designed. |
| Worker | Evaluate pending listings, publish approvals, and expire eligible listings | Designed |
| PostgreSQL 17 | Persist reference data and listing state and arbitrate concurrent writes | Reference schema (`20260101_0001`) and 26-column listing schema (`20260101_0002`) implemented. |

The service runs on Python 3.12 with synchronous SQLAlchemy Core and psycopg 3. Inbound HTTP and worker adapters call application use cases. Application code owns listing transaction boundaries. PostgreSQL adapters execute queries and acquire locks. Policy functions take explicit inputs and return deterministic results. Duplicate arbitration supplies a database-backed fact to the decision.

## From request to visible outcome

| Operation | State and result |
| --- | --- |
| Submit | Commit a new `pending` listing and return 202. An exact replay returns 200 with the current status. |
| Automated moderation | A guarded write moves `pending` to `auto_rejected`, `needs_human`, or `auto_approved`. |
| Human decision | Resolve only `needs_human`. Approval passes duplicate arbitration and atomically writes `human_outcome='approved'` with `status='published'`; rejection writes `human_outcome='rejected'` with `status='rejected'`. Concurrent or repeated decisions return 409. |
| Publish | Automated approval uses `pending -> auto_approved`, then a separate guarded immediate-publication transaction. The worker recovers committed automated approvals awaiting publication. |
| Expire | With TTL enabled, advance eligible `published` listings to `expired` using database time. |

The API supports submission, lookup by ID, filtered listing, and human decisions under `/v1/listings`. The automated and human results are retained separately on the listing. The public human result includes moderator ID and note. Structured reasons carry the applicable `DEFAULT` or `HUMAN` marker. Drafts and authentication are outside scope.

### Request and replay contract

Validate the schema first, resolve idempotency second, and validate seller/category references before inserting a new listing. The optional `Idempotency-Key` is globally unique, nullable, case sensitive, and reserved only by a committed listing. Its lifetime follows that listing. Store the full JSONB request only when the key is present. Compare full JSON values, including unknown fields. A changed payload under the same key returns 409.

Accept UTF-8 JSON within 1 MiB and depth 64. Reject duplicate object keys, NUL, unpaired surrogates, and nonfinite numbers. Integer fields require lexical JSON integers within int64. The header key is ASCII, limited to 128 characters, and excludes whitespace and commas. Use the contract's response shapes and a uniform error envelope. Validate list filters and limits. Sort newest first with ID as the tie-breaker.

### Inbound HTTP parsing and validation (M2.1)

Implemented without persistence dependencies under `src/listing_moderation/adapters/inbound/http/`:

- **Bounded streaming and strict JSON parsing (`request_parsing.py`, `json_parser.py`):** `read_bounded_body` enforces the 1 MiB (`1,048,576`-byte) limit incrementally while iterating `request.stream()` (with a safe fast-path for oversized `Content-Length` headers) and returns `413 payload_too_large` before unbounded buffering. `parse_strict_json_bytes` / `parse_strict_json_text` decode strict UTF-8 and run a pure iterative RFC 8259 parser (zero Python recursion, preventing `RecursionError`) requiring a top-level JSON object, maximum container depth 64 (root object = depth 1), unique keys at every nesting level including equivalent escape sequences, and rejecting BOMs, NUL (`\x00` and `\u0000`), unescaped control characters, unpaired surrogates, `NaN`, and `Infinity`. JSON numbers are retained as lossless `JsonNumber` literals (avoiding `float` conversion and >4300-digit `int` conversion failures on unknown fields) alongside the verbatim `raw_text` for future PostgreSQL `JSONB` insertion. PostgreSQL-specific `JSONB` representability checks remain in M2.2.
- **Explicit `Content-Type` policy (`validation.py`):** `Content-Type` is not mandatory (omitted or empty headers are accepted and no undocumented `415` status is introduced). When supplied, duplicate `Content-Type` headers, malformed parameters, or any non-UTF-8 `charset` parameter are rejected with `400 invalid_request`.
- **Request, header, query, and path validators (`validation.py`, `request_parsing.py`):**
  - `validate_listing_payload`: validates `seller_id` and `category_id` as required strings (allowing empty strings; reference checks stay in M2.2), `title` length `1..200` (allowing whitespace-only), `description` length `0..5000`, and `price_vnd` as a lexical JSON integer in `0..9223372036854775807` (rejecting floats, exponents, booleans, strings, and `null`), while preserving unknown fields and `raw_json`.
  - `validate_human_decision_payload`: validates `decision` (`approve` or `reject`), `moderator_id` (required string, empty allowed), and optional `note` string, distinguishing omitted `note` (`None`) from explicit `""` and rejecting explicit `null`.
  - `validate_idempotency_key_headers`: inspects raw ASGI headers case-insensitively (`_get_header_values`), accepts 0 or 1 occurrence, enforces `1..128` visible ASCII characters excluding whitespace and commas without trimming or normalizing case, and rejects invalid or duplicate headers with `400 invalid_idempotency_key`.
  - `validate_listing_query_params`: validates optional `seller_id` (empty string allowed), optional `status` (`ListingStatus`), and optional `limit` (default `20`, strict integer `1..100`), ignores unknown parameters, and rejects malformed values or repeated recognized parameters with `400 invalid_query`.
  - `parse_listing_id`: validates canonical hyphenated UUID strings and maps malformed values to `404 listing_not_found`.
- **Uniform errors and OpenAPI schemas (`errors.py`, `schemas.py`, `app.py`):** `register_exception_handlers` maps `ApiError`, `RequestValidationError`, `StarletteHTTPException`, and unexpected `Exception` to `{"error": {"code": "...", "message": "..."}}` (`400 invalid_request`, `400 invalid_idempotency_key`, `400 invalid_query`, `404 listing_not_found`, `409 idempotency_conflict`, `413 payload_too_large`, `422 unknown_seller`/`unknown_category`, `503 service_unavailable`, `500 internal_error`) using static messages so raw inputs, SQL details, credentials, and stack traces never appear in public responses. `schemas.py` defines `ListingAcceptedResponse`, `ListingResponse`, `DecisionResponse`, `ReasonResponse` (omitting `detail` when absent to satisfy non-nullable OpenAPI `detail`), `ListingCollectionResponse`, and `ErrorResponse` reusing domain `ListingStatus`, `AutomatedOutcome`, and `HumanOutcome`. Health probes (`/livez`, `/readyz`) are unchanged.

### Listing submission and idempotency (M2.2)

Implemented across `src/listing_moderation/adapters/inbound/http/listing_routes.py`, `src/listing_moderation/application/submissions.py`, and `src/listing_moderation/adapters/outbound/postgres/listings.py`:

- **Transport and threadpool isolation:** `POST /v1/listings` reuses M2.1 `parse_listing_request` and `parse_idempotency_key` dependencies, then dispatches synchronous database work via `run_in_threadpool` so blocking PostgreSQL I/O stays off the FastAPI event loop. `POST /v1/listings/{id}/decision` remains unimplemented (`404`).
- **Transaction ownership and precedence (`READ COMMITTED`):** `ListingSubmissionService.submit` owns the transaction boundary via `PostgresListingSubmissionUnitOfWork` (using `create_db_engine(..., isolation_level="READ COMMITTED", hide_parameters=True)`), while repository functions operate on caller-owned SQLAlchemy Core connections without committing independently:
  1. HTTP transport, `Idempotency-Key`, strict JSON, and schema validation (M2.1).
  2. PostgreSQL JSONB representability validation (`SELECT jsonb_typeof(CAST(:raw_json AS jsonb))`) for both keyed and unkeyed requests, binding the original validated UTF-8 JSON text directly as a SQL parameter without Python float conversion or decoding the payload back from PostgreSQL.
  3. For keyed requests, `find_idempotency_match` queries `listings` by `idempotency_key` and evaluates `submission_payload = CAST(:raw_json AS jsonb)` inside PostgreSQL, returning only `(id, status, payload_matches)`. Equal payloads return `200` with the current stored status without mutating the row; unequal payloads roll back and return `409 idempotency_conflict`.
  4. For new submissions, ordinary non-locking reads verify `sellers` (`422 unknown_seller`) and `categories` (`422 unknown_category`).
  5. `try_insert_pending_listing` generates the listing UUID in application code, preserves original `title`/`description`, computes `normalized_title`/`normalized_description` via `normalize_duplicate_text`, stores `submission_payload` only when keyed, uses PostgreSQL `now()` for `created_at`, leaves moderation/lifecycle fields `NULL` and retry defaults untouched, and executes `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING id, status`.
  6. If insertion wins, the transaction commits before HTTP `202` (`status: "pending"`) is returned. If insertion loses a concurrent unique-key race (`RETURNING` yields no row), a **separate `SELECT` statement** under `READ COMMITTED` observes the committed winner and returns `200` (equal JSONB) or `409` (different JSONB). No seller approval locks, inline R1–R5 rules, advisory locks, in-memory caches, or `SERIALIZABLE` isolation are used.
- **Commit ambiguity and retry safety:** A confirmed pre-commit failure or server-rejected rollback leaves no listing committed and releases the `Idempotency-Key`. However, a connection drop or transport failure during `COMMIT` (for example SQLSTATE `08007` or TCP reset after PostgreSQL commits) leaves the transaction outcome unknown to the caller: the API returns `503 service_unavailable` (never `202`), even though PostgreSQL may already have committed the row. Retrying a **keyed** submission with the same `Idempotency-Key` and equal payload is safe in both cases (`200` if committed, `202` if rolled back). Retrying an **unkeyed** submission after an ambiguous `503` can create a duplicate `pending` listing because there is no idempotency key to correlate the retry.
- **Committed-key visibility boundary:** Under `READ COMMITTED`, if a concurrent request carrying an invalid seller/category executes Step 3 after a competing valid request has committed the same key, it resolves replay/conflict (`200`/`409`); if it executes Step 3 before the winner commits, it proceeds to Step 4 and fails with `422` without reserving the key.
- **Connection, pool, and PostgreSQL timeout bounds (`config.py`, `engine.py`):** `create_db_engine` configures `connect_timeout=3s`, `pool_size=5`, `max_overflow=10`, `pool_timeout=5s`, `pool_pre_ping=True`, and session defaults `lock_timeout=2000ms` (`2s`), `statement_timeout=5000ms` (`5s`), and `idle_in_transaction_session_timeout=15000ms` (`15s`). `PostgresReadinessChecker` narrows `statement_timeout` locally to `2000ms` (`2s`) for `/readyz`. A `lock_timeout` (`55P03`) on `INSERT ... ON CONFLICT DO NOTHING` fails fast with `503 service_unavailable`. Graceful HTTP/worker shutdown bounds (`15s`) remain planned for the worker/ops milestones.
- **Database error classification and log hygiene:** Only recognized PostgreSQL JSONB-cast `DataError` SQLSTATEs (`22P02`, `22003`, `22021`, `22023`, `22032`) inside `validate_jsonb_object_representability` map to `400 invalid_request`; foreign-key violations (`23503`) on `fk_listings_seller_id` / `fk_listings_category_id` map to `422`; transient/infrastructure failures (`OperationalError`, `InterfaceError`, `DisconnectionError`, pool/socket timeouts, `connection_invalidated`, and SQLSTATEs `08*`, `53*`, `57*`, `25P03`, `40001`, `40003`, `40P01`, `55P03`) map to `503 service_unavailable`; all other `SQLAlchemyError`s (including non-JSONB `DataError`, non-FK `IntegrityError`, `ProgrammingError`, `40002`) map to `500 internal_error`. Because `hide_parameters=True` does not redact PostgreSQL's own `DETAIL:`/`CONTEXT:` lines (which can echo `idempotency_key` values or JSON excerpts), PostgreSQL adapters log only `type(exc).__name__` and `sqlstate` and raise sanitized `DatabaseUnavailableError`/`DatabaseInternalError` (`application/errors.py`) with `from None`, keeping raw request bodies, keys, query parameters, bound values, SQL, and driver diagnostics out of public responses and routine application logs.

### Listing query API and current-decision projection (M2.3)

Implemented across `src/listing_moderation/domain/listings.py`, `src/listing_moderation/application/queries.py`, `src/listing_moderation/application/errors.py`, `src/listing_moderation/adapters/outbound/postgres/listings.py`, and `src/listing_moderation/adapters/inbound/http/`:

- **Read-only endpoints and transport (`listing_routes.py`, `app.py`):** `GET /v1/listings/{id}` and `GET /v1/listings` are mounted alongside `POST /v1/listings`, reuse M2.1 `parse_listing_id_path` (`404 listing_not_found` on malformed UUIDs or missing rows) and `parse_listing_query` (`400 invalid_query` on invalid/duplicate recognized query params; unknown params ignored), and dispatch synchronous `ListingQueryService` reads via `run_in_threadpool` off the FastAPI event loop. No business writes, moderation, or lifecycle transitions occur during reads. `POST /v1/listings/{id}/decision` remains unimplemented (`404 not_found`).
- **Minimal PostgreSQL read projection (`PostgresListingQueryStore`, `ListingView`):** Both queries execute a single parameterized, non-locking `SELECT` under `READ COMMITTED` over only the 14 public-facing columns (`id`, `seller_id`, `category_id`, `title`, `description`, `price_vnd`, `status`, `created_at`, `automated_outcome`, `automated_reasons`, `automated_decided_at`, `human_outcome`, `human_reasons`, `human_decided_at`). `submission_payload`, `idempotency_key`, `normalized_title`, `normalized_description`, `published_at`, `expired_at`, and all retry metadata columns are never selected or decoded during reads. Queries use zero joins, zero `SELECT FOR UPDATE`/seller locks, and release connections cleanly on both success and failure. Collection queries apply exact `seller_id`, `status`, `AND` semantics, `ORDER BY created_at DESC, id DESC`, and `LIMIT` (`1..100`, default `20`) directly in PostgreSQL using the existing primary key and `(created_at DESC, id DESC)` / `(seller_id, created_at DESC, id DESC)` / `(status, created_at DESC, id DESC)` indexes, returning `200 {"items": []}` for empty results, unknown sellers, or empty `seller_id`.
- **Single-phase current-decision projection (`derive_current_decision`, `ListingResponse`):** `ListingView` and `ListingRecord` share `derive_current_decision`, which projects `outcome`, `reasons`, and `decided_at` atomically from a single committed phase—human result when present, else automated result, else `None` (`decided_at: null`, `decision: null` for `pending`)—and raises `ValueError` if a phase is incomplete rather than mixing phases or fabricating reasons. Human approvals remain `status: "published"` (never `auto_approved`), publication and expiry never alter projected decision fields or `decided_at`, structured reason `detail` objects (including `moderator_id` and optional `note`) survive nested HTTP serialization, and `ReasonResponse` omits absent non-nullable `detail` keys. Database outages and unexpected database failures reuse the sanitized `503 service_unavailable` / `500 internal_error` classification.

## Approval and duplicate arbitration

1. Evaluate R1 and report all distinct original matched terms. A hit rejects immediately. Match literal terms at case-insensitive word boundaries with NFKC, casefolding, and whitespace normalization. Explicit Vietnamese aliases and limited hyphen/dotted variants cover known cases. Global accent stripping and fuzzy matching are outside the policy.
2. If R1 clears, run R3. Compare exact seller, category, and price, plus title and description normalized with NFC, lowercase, NFC again, and collapsed whitespace. Search active `auto_approved` and `published` rows.
3. If R3 clears, R4 trust >= 80 approves directly. Otherwise evaluate both R2 and R5 for escalation, using exact integer inequalities for R2.

Approval and expiry transactions use READ COMMITTED and lock the target listing first, then the seller row with `FOR NO KEY UPDATE`; every R3 check, including escalation, follows this order. The duplicate query runs after the seller lock as a fresh ordinary `SELECT`, excludes the target itself, considers active `auto_approved` and `published` rows, and uses neither candidate row locks nor `SKIP LOCKED`. The first successful active transition commit wins: an automated loser is rejected by R3, while a human loser returns 409 and leaves the listing unchanged. Worker seller locks use `NOWAIT` with a short 100–300 ms defer and do not consume the failure budget; human approval uses bounded blocking. Human rejection does not require the seller lock. Publication does not change active membership; expiry can remove it.

The accepted A11 design makes human approval and publication one atomic database transaction: `needs_human -> published` with the human result, while human rejection is `needs_human -> rejected`. Automated approval remains `pending -> auto_approved` followed by a separate guarded immediate-publish transaction that writes its phase result and status atomically; recovery handles a committed approval whose publication transaction did not complete. A nullable unique idempotency key arbitrates simultaneous submissions with PostgreSQL-side JSONB replay and conflict resolution (implemented in M2.2). There is no independent database unique constraint for active identity, so the cross-row guarantee holds only when every application write path follows this protocol; arbitrary SQL is not protected. Lock contention can reduce throughput and there is no unconditional liveness guarantee. Restart guarantees are limited to the session volume; teardown loses the volume, and evaluation or external effects are not exactly-once.

The implemented 26-column `listings` schema embeds the data needed for these transitions. It excludes redundant current-decision columns, separate jobs and history tables, a persisted duplicate fingerprint, and a fixed `expires_at`.

## Listing persistence model (M1.2)

Implemented in Alembic revision `20260101_0002` (parent `20260101_0001`) and mirrored in SQLAlchemy Core (`src/listing_moderation/adapters/outbound/postgres/schema.py`), with pure domain types and text normalization in `src/listing_moderation/domain/listings.py` and caller-owned connection helpers in `src/listing_moderation/adapters/outbound/postgres/listings.py`.

### Schema and column groups (26 columns)

| Group | Columns |
| --- | --- |
| Listing core (8) | `id UUID PRIMARY KEY` (app-generated), `seller_id TEXT NOT NULL` (`FK -> sellers.id ON DELETE RESTRICT`), `category_id TEXT NOT NULL` (`FK -> categories.id ON DELETE RESTRICT`), `title TEXT NOT NULL`, `description TEXT NOT NULL`, `price_vnd BIGINT NOT NULL`, `status TEXT NOT NULL DEFAULT 'pending'`, `created_at TIMESTAMPTZ NOT NULL DEFAULT now()` |
| Idempotency (2) | `idempotency_key VARCHAR(128) COLLATE "C"` (nullable, globally unique), `submission_payload JSONB` (nullable) |
| Duplicate identity (2) | `normalized_title TEXT COLLATE "C" NOT NULL`, `normalized_description TEXT COLLATE "C" NOT NULL` |
| Automated result (3) | `automated_outcome TEXT`, `automated_reasons JSONB`, `automated_decided_at TIMESTAMPTZ` (all nullable) |
| Human result (3) | `human_outcome TEXT`, `human_reasons JSONB`, `human_decided_at TIMESTAMPTZ` (all nullable) |
| Lifecycle (2) | `published_at TIMESTAMPTZ`, `expired_at TIMESTAMPTZ` (both nullable) |
| Retry metadata (6) | `failure_count INTEGER NOT NULL DEFAULT 0`, `next_attempt_at TIMESTAMPTZ`, `last_error_code TEXT`, `last_failed_at TIMESTAMPTZ`, `processing_blocked_at TIMESTAMPTZ`, `retry_generation BIGINT NOT NULL DEFAULT 0` |

Current decision and `decided_at` are derived from the human result when present, falling back to the automated result (`ListingRecord.current_*`). Human moderator ID and optional note are carried inside structured `human_reasons` details. SQLAlchemy `JSONB(none_as_null=True)` ensures Python `None` binds as SQL `NULL` rather than JSON `null`.

### Constraints, lifecycle matrix, and 3VL safety

- **Keys and references:** `pk_listings`, `fk_listings_seller_id` (`ON DELETE RESTRICT`), `fk_listings_category_id` (`ON DELETE RESTRICT`), and `uq_listings_idempotency_key` (standard PostgreSQL `NULLS DISTINCT`, permitting multiple SQL `NULL` keys). Active-identity uniqueness is intentionally excluded from the schema so application transactions own cross-row duplicate arbitration.
- **Value bounds:** `ck_listings_title_length` (`char_length(title)` in `1..200`, admitting whitespace-only titles), `ck_listings_description_length` (`0..5000`), `ck_listings_price_nonnegative` (`price_vnd >= 0`; signed int64 upper bound enforced by PostgreSQL `BIGINT`), `ck_listings_failure_count_nonnegative`, and `ck_listings_retry_generation_nonnegative`.
- **Container and phase consistency:** `ck_listings_status_valid`, `ck_listings_idempotency_consistency` (key and payload both SQL `NULL`, or non-empty key with `jsonb_typeof(submission_payload) = 'object'`), `ck_listings_automated_result_consistency` (all three `NULL`, or outcome in `('approved', 'rejected', 'escalated')` with JSON array reasons and timestamp), and `ck_listings_human_result_consistency` (all three `NULL`, or outcome in `('approved', 'rejected')` with JSON array reasons and timestamp). JSON `null` is distinct from SQL `NULL` and rejected for payload and reasons.
- **Lifecycle matrix (`ck_listings_lifecycle_matrix`):** Enforces all nine valid stored combinations of `(status, automated_outcome, human_outcome, published_at, expired_at)` in both Alembic revision `20260101_0002` and SQLAlchemy Core metadata using explicit `IS NULL` / `IS NOT NULL` predicates wrapped in `(...) IS TRUE` so SQL three-valued logic (`UNKNOWN`) cannot admit invalid rows:
  - `pending`: both outcomes and lifecycle timestamps `NULL`.
  - `auto_approved`: automated approval awaiting publication (`automated_outcome='approved'`, `human_outcome IS NULL`), with `published_at` and `expired_at` `NULL`; it counts as active for R3 and is eligible for worker publication recovery.
  - `auto_rejected`: `automated_outcome='rejected'`, `human_outcome`, `published_at`, `expired_at` all `NULL`.
  - `needs_human`: `automated_outcome='escalated'`, `human_outcome`, `published_at`, `expired_at` all `NULL`.
  - `published`: automated approval with `automated_outcome='approved'`, `human_outcome IS NULL`, or human approval with `automated_outcome='escalated'`, `human_outcome='approved'`; `published_at` is present and `expired_at` is `NULL`.
  - `rejected`: `automated_outcome='escalated'`, `human_outcome='rejected'`, `published_at` and `expired_at` `NULL`.
  - `expired`: either an automated approval (`automated_outcome='approved'`, `human_outcome IS NULL`) or a human approval after escalation (`automated_outcome='escalated'`, `human_outcome='approved'`), with both `published_at` and `expired_at` present.
  - The human approval path is published atomically and therefore has no separate publication-recovery window. `openapi.yaml` is unchanged.

### Normalization and PostgreSQL collations

- `normalize_duplicate_text` applies `NFC -> Unicode .lower() -> NFC`, then collapses Unicode whitespace to single ASCII spaces and trims edges. Punctuation, accents, and original `title`/`description` are preserved; NFKC, casefolding, accent stripping, and fuzzy matching are excluded.
- On `postgres:17-alpine`, the database default collation is `en_US.utf8` (`libc`, deterministic), inherited by `sellers.id` and `categories.id`. Keeping `listings.seller_id` and `listings.category_id` on the default collation avoids PostgreSQL `indeterminate_collation` errors when joining against `sellers` and `categories` while preserving deterministic, case-sensitive equality. `idempotency_key`, `normalized_title`, and `normalized_description` use explicit `COLLATE "C"` for locale-independent, byte-exact comparison and uniqueness.

### Index rationale

All partial-index predicates are immutable; time-dependent eligibility (`next_attempt_at <= now()`, `published_at <= now() - ttl`) stays in the query. Long `normalized_description` values are not indexed directly.

| Index | Columns / Order | Partial Predicate | Supported Query Shape |
| --- | --- | --- | --- |
| `ix_listings_created_at_id_desc` | `(created_at DESC, id DESC)` | None | Unfiltered newest-first reads (`GET /v1/listings`). |
| `ix_listings_seller_created_at_id_desc` | `(seller_id, created_at DESC, id DESC)` | None | Seller-filtered newest-first reads (`?seller_id=...`) and `sellers` FK checks. |
| `ix_listings_status_created_at_id_desc` | `(status, created_at DESC, id DESC)` | None | Status-filtered newest-first reads (`?status=...`). |
| `ix_listings_active_duplicate_candidates` | `(seller_id, category_id, price_vnd)` | `WHERE status IN ('auto_approved', 'published')` | R3 active duplicate candidate narrowing before comparing `normalized_title` and `normalized_description`. |
| `ix_listings_pending_work` | `(next_attempt_at ASC NULLS FIRST, created_at ASC, id ASC)` | `WHERE status = 'pending' AND processing_blocked_at IS NULL` | Pending moderation claim: excludes blocked rows; fresh rows (`next_attempt_at IS NULL`) are immediately eligible and scanned first (`NULLS FIRST`), followed by due retries (`next_attempt_at <= now()`). |
| `ix_listings_publish_recovery` | `(created_at ASC, id ASC)` | `WHERE status = 'auto_approved'` | Publication recovery for automated approvals stored as `auto_approved`, in stable oldest-first `(created_at ASC, id ASC)` scan order. |
| `ix_listings_expiry_candidates` | `(published_at ASC, id ASC)` | `WHERE status = 'published'` | Expiry candidate scan for `published_at <= now() - :ttl` in oldest-published-first `(published_at ASC, id ASC)` order. |

**Deferred indexes:** Indexes for blocked-work operator inspection (`processing_blocked_at IS NOT NULL`) and any alternative publish-recovery ordering (such as decision timestamp or publish-specific backoff) are deferred until the worker and operator milestones choose those policies.

## Worker behavior under load and failure

Run two workers by default. Each cycle takes at most one item from each pass in order: publish recovery, pending moderation, expiry. Workers claim target rows with `SKIP LOCKED`; this is for work-item claiming, never for R3 duplicate checks. Seller locks use `FOR NO KEY UPDATE NOWAIT`, with 100–300 ms deferral on contention and no failure-budget charge. Human approval uses bounded blocking; human rejection does not need a seller lock. Expiry uses the same target-then-seller lock order. These are planned guarantees until worker and endpoint implementations are verified.

State changes are atomic and conditional. Roll back an unsuccessful evaluation before recording an eligible failure in a separate transaction. Guard the failure write by expected status and proposed `retry_generation`, and increment the counter atomically. Cap eligible failures at five per listing. Lock contention, deadlocks, and database errors leave that budget untouched. Provide internal inspection and guarded requeue for exhausted work.

Poll every 200 ms. Retry backoff starts at 1 s and caps at 30 s, with a 30 s global backoff. Proposed bounds are 2 s for locks, 5 s for statements, 15 s for idle transactions, and 15 s for shutdown. Dynamic TTL defaults to disabled. Coordinate a restart across workers when changing it.

## Launch, readiness, and review

Each `make run` has its own Compose project and volume. Data survives within the session and normal shutdown removes the volume. `make test` provisions separate dependencies. Bootstrap runs before the API. Seed values are authoritative per key, upserted together with the readiness marker, and unrelated rows survive. Run bootstrap as a dedicated startup task.

`/livez` reports that the API can answer. `/readyz` checks PostgreSQL and the bootstrap marker. Worker diagnostics are independent of API readiness. The baseline (`a696681`, `4aebbf7`) shipped bootstrap, reference tables, and health probes; M1.2 (`38b1e14`) added the 26-column `listings` migration (`20260101_0002`), SQLAlchemy Core metadata, duplicate normalization, and PostgreSQL 17 persistence tests; M2.1 (`8440e3f`) added pure strict JSON parsing, bounded streaming body reads, request/header/query/path validation, OpenAPI response schemas, and uniform non-leaking error handling; M2.2 (`ee3ad33`) implemented `POST /v1/listings` submission, atomic `READ COMMITTED` persistence, PostgreSQL JSONB representability/equality, and concurrency-safe idempotency; M2.3 implements read-only `GET /v1/listings/{id}` and `GET /v1/listings` with minimal 14-column PostgreSQL projections and single-phase current-decision derivation while keeping moderation rules, workers, and human resolution planned. The approximately 83-second listener timing from M1.1 remains reported history; full cold HTTP startup still needs its own cold-cache measurement.

Keep this as the system design across milestones. Update the affected sections with code and test evidence as they ship. See [assumptions](ASSUMPTIONS.md), [the API contract](openapi.yaml), and [the submission notes](AI-NOTES.md).
