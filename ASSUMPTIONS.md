# Assumptions

This log records exercise ambiguities, the decisions I made, and their consequences. [openapi.yaml](openapi.yaml) remains the authoritative HTTP contract. Implementation details and operational defaults live in [ARCHITECTURE.md](ARCHITECTURE.md). Planned decisions are marked explicitly.

## A1 — Trusted sellers and mandatory rejection

**Ambiguity:** §2 says R1 matches are “always rejected,” R3 rejects a listing when the seller already has the same active listing, and R4 “bypasses moderation entirely.”

**Decision:** Implemented in pure domain rules (M3.1), automated moderation worker (M3.2), automated publication (M3.3), and human moderation resolution (M4.1). `domain/moderation.py` runs R1 first and, if clear, evaluates R3 from explicit caller-supplied duplicate facts before applying R4 (`trust_score >= 80`). `AutomatedModerationService` (`application/moderation.py`) evaluates R1 first without locking the seller, and only after R1 clears acquires the seller row lock (`FOR NO KEY UPDATE NOWAIT`), queries active duplicates, and evaluates R3 -> R4 -> (R2, R5) -> DEFAULT. Trust at or above 80 bypasses R2 and R5 only (including for trusted unverified sellers) without executing bypassed rules. `HumanModerationService` (`application/moderation.py`) enforces R3 on human approval without re-running R1, R2, R4, or R5.

**Rationale:** Preserve the explicit rejection guarantees while giving trust a meaningful bypass. A product policy that explicitly exempts trusted sellers from prohibited content or duplicates would change this choice.

**Cost of being wrong:** An absolute-R4 interpretation would publish trusted listings this design rejects. Putting R4 first would permit prohibited or duplicate listings.

## A2 — Draft and submission

**Ambiguity:** §2 draws “draft” before “pending,” but says POST returns “202 Accepted” with status “pending.” The OpenAPI status enum has no draft.

**Decision:** Implemented (M2.2). `POST /v1/listings` commits a `pending` listing directly and returns `202 Accepted` without inline moderation. There is no draft endpoint or stored draft.

**Rationale:** The HTTP contract defines the point where this service takes ownership. A separate draft editor or resumable submission requirement would justify persistent drafts.

**Cost of being wrong:** Clients needing server-side drafts must keep drafts elsewhere or wait for a new API.

## A3 — What counts as the same active listing

**Ambiguity:** §2 says “another active listing that is the same as this one” without defining active or same.

**Decision:** Implemented in persistence (M1.2), pure domain R3 evaluation (M3.1), automated worker seller-locked arbitration (M3.2), and human-approval R3 recheck (M4.1). Match seller, category, exact integer price, and title/description normalized using NFC, Unicode lowercase, NFC again, and collapsed Unicode whitespace (`normalize_duplicate_text` and `DuplicateIdentity` in `domain/listings.py`). `normalized_title` and `normalized_description` use `COLLATE "C"`, while `seller_id` and `category_id` retain the deterministic default collation matching `sellers.id` and `categories.id`. Active means `auto_approved` or `published`, indexed via `ix_listings_active_duplicate_candidates` (`WHERE status IN ('auto_approved', 'published')`) without schema-level uniqueness so application transactions arbitrate duplicates and exclude the candidate itself. Both `PostgresAutomatedModerationTransaction.find_active_duplicates` (after `FOR NO KEY UPDATE NOWAIT`) and `PostgresHumanModerationTransaction.find_active_duplicates` (after bounded blocking `FOR NO KEY UPDATE`) share `_find_active_duplicates` / `build_active_duplicates_query` to run a fresh ordinary non-locking `SELECT` (no candidate row locks or `SKIP LOCKED`) under `READ COMMITTED`, feeding `DuplicateCheckResult.completed(...)` into `evaluate_r3_duplicate`, which verifies `ACTIVE_LISTING_STATUSES`, self-exclusion, and `DuplicateIdentity` equality and fails closed if the check is unavailable.

**Rationale:** This catches formatting variants and protects approved inventory during publication. Product examples of edits that should count as the same listing would guide wider matching.

**Cost of being wrong:** A narrower definition allows duplicate visibility. A broader definition could reject intentional variants or listings still under review.

## A4 — Duplicate arbitration after human escalation

**Ambiguity:** §2 limits human resolution to “a listing in needs_human” and requires one winner for concurrent human decisions. It does not say whether a moderator can override R3.

**Decision:** Implemented (M4.1). `HumanModerationService.resolve` guarantees at most one committed human decision per listing and rechecks R3 for human approval inside a single `READ COMMITTED` transaction: it locks the target listing first (`FOR UPDATE`, no `SKIP LOCKED`), verifies `needs_human` with valid automated escalation and no prior human decision (`409 invalid_listing_status` for ineligible listings, concurrent losers observing the committed winner, and repeated decisions), then acquires the seller row lock (`FOR NO KEY UPDATE`, bounded by session `lock_timeout=2s`, where bounded lock contention timeouts or deadlocks return `503 service_unavailable` rather than `409`) and runs a fresh ordinary non-locking active-duplicate `SELECT` against both `auto_approved` and `published`. If an active duplicate exists, the transaction rolls back without mutating the listing and returns `409 duplicate_active_listing`. Human rejection skips the seller lock and duplicate lookup.

**Rationale:** Another listing can become active while review is pending. The same approval invariant should hold for worker and moderator. An explicit moderator override policy would change the decision.

**Cost of being wrong:** If review is meant to override duplicates, a moderator cannot approve until the conflict clears. Seller-level locking also serializes unrelated approvals for a busy seller.

## A5 — Keyword matching beyond case

**Ambiguity:** §2 requires a “case-insensitive, word-boundary match,” without prescribing Unicode normalization or obfuscation handling.

**Decision:** Implemented in pure domain rules (M3.1). `evaluate_r1_banned_keywords` (`domain/moderation.py`, backed by `domain/keyword_matching.py`) evaluates `title` and `description` independently using `NFKC -> casefold -> NFKC -> collapse Unicode whitespace` and Unicode `\w` word boundaries (`(?<!\w)...(?!\w)`, so hyphen-delimited `fake-phone` matches while identifier-like `fake_phone` and `faker` do not). It supports explicit Vietnamese aliases (`hang gia` -> `hàng giả`, `hang nhai` -> `hàng nhái`) and bounded hyphen/dotted obfuscation (`f-a-k-e`, `f.a.k.e`, `hang-gia`, `hàng-giả`, `hang.gia`, `hàng.giả`) with lookaround boundary guards so extended forms like `f.a.k.e.r` and `f-a-k-e-r` do not match. One deterministic reason per distinct matched original seed term is emitted (preserving the verbatim seed term in `message` and `detail.keyword`, plus ordered `matched_fields` and `match_methods`). Global accent stripping, leetspeak, fuzzy matching, and homoglyph detection are excluded (protecting legitimate Vietnamese text such as `"Mặt hàng giá rẻ"` and `"Hàng gia dụng"`).

**Rationale:** A bounded normalization policy keeps rejection reasons reproducible. A labeled corpus of missed matches and false positives would justify expanding it.

**Cost of being wrong:** Literal-only matching can miss simple variants. Broad accent stripping can reject legitimate Vietnamese words.

## A6 — Price boundaries and combined escalation

**Ambiguity:** §2 says “more than 3× or less than one-third” for R2 and independently sends unverified sellers to review under R5.

**Decision:** Implemented in pure domain rules (M3.1); worker/database orchestration planned (M3.2+). `evaluate_r2_price_anomaly` (`domain/moderation.py`) uses exact arbitrary-precision integer comparisons (`price_vnd > 3 * median_price_vnd` for `above_upper_bound`, `3 * price_vnd < median_price_vnd` for `below_lower_bound`) with no floating-point division or rounding; equality at either threshold does not fire R2, and missing or invalid category/price facts raise `ModerationFactError`. After R1 and R3 clear and R4 does not apply, `evaluate_post_r1_moderation` evaluates both R2 and R5 and retains both reasons in deterministic order (`R2` before `R5`).

**Rationale:** Exact arithmetic follows the strict inequalities and avoids rounding at the boundaries. Evaluating both rules gives the moderator useful context.

**Cost of being wrong:** Inclusive thresholds would escalate additional listings. Returning only the first reason would hide a second valid reason.

## A7 — Idempotency identity and lifetime

**Ambiguity:** §2 says “two requests ... with the same key must produce exactly one listing.” OpenAPI distinguishes a replay from reuse with a different body but leaves key scope and equality open.

**Decision:** Implemented (M1.2 persistence, M2.1 header/payload parsing, M2.2 submission/replay/conflict). `listings` stores an optional global, case-sensitive `idempotency_key` (`VARCHAR(128) COLLATE "C"`, uniquely constrained with PostgreSQL `NULLS DISTINCT` so multiple SQL `NULL` rows are allowed) paired with `submission_payload` (`JSONB`, stored only when keyed via `CAST(:raw_json AS jsonb)` and enforced by `ck_listings_idempotency_consistency`). `POST /v1/listings` validates single-occurrence `Idempotency-Key` headers (`1..128` visible ASCII excluding whitespace and commas, case-preserving, `400 invalid_idempotency_key`), evaluates full JSONB equality inside PostgreSQL (`submission_payload = CAST(:raw_json AS jsonb)`, including unknown fields and without decoding the stored payload back to Python), returns `200` with the current stored status on equal replay (preserving terminal/expired state and all timestamps/metadata), and returns `409 idempotency_conflict` on mismatch. Concurrent races use `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING id, status` followed by a separate `READ COMMITTED` `SELECT` to observe the committed winner. A confirmed rollback does not reserve the key, whereas a connection failure during `COMMIT` leaves transaction outcome ambiguous (`503 service_unavailable`, never `202`): retrying a keyed submission with the same payload safely converges (`200` if committed, `202` if rolled back), while retrying an unkeyed submission after an ambiguous `503` can create a duplicate `pending` listing. For concurrent requests containing invalid references, visibility follows the `READ COMMITTED` committed-key boundary: a request observes the key only if the winner committed before its Step 3 lookup, otherwise it fails reference validation (`422`) without reserving the key.

**Rationale:** Global uniqueness fits the API without caller authentication. JSON equality tolerates formatting changes and detects altered extension data. Separate tenant identities or a defined replay window would justify a different scope.

**Cost of being wrong:** Clients reusing keys across logical namespaces can collide. Comparing raw bytes would reject harmless formatting changes, while comparing known fields only can miss changed intent.

## A8 — Validation precedence and transport limits

**Ambiguity:** §2 calls OpenAPI “normative where it speaks and extensible where it does not.” The contract distinguishes invalid bodies, key conflicts, and unknown references without ordering all checks or specifying every parser limit.

**Decision:** Implemented for `POST /v1/listings` (M2.1–M2.2). Validate HTTP transport, header, strict UTF-8 JSON, and schema first; validate PostgreSQL JSONB representability second (for both keyed and unkeyed requests via `SELECT jsonb_typeof(CAST(:raw_json AS jsonb))`); resolve an existing committed idempotency key third; verify `sellers` (`422 unknown_seller`) and `categories` (`422 unknown_category`) fourth; and insert/commit atomically fifth. Accept strict UTF-8 top-level JSON objects within 1 MiB (enforced incrementally while streaming, returning `413 payload_too_large`) and nesting depth 64 (root object = depth 1). Reject duplicate keys (including escaped equivalents), NUL (`\x00` / `\u0000`), unpaired surrogates, and nonfinite values (`NaN`, `Infinity`). `price_vnd` requires a lexical JSON integer within signed int64 (`0..9223372036854775807`); unknown fields are preserved losslessly without float conversion, and only recognized PostgreSQL JSONB-cast `DataError` SQLSTATEs (`22P02`, `22003`, `22021`, `22023`, `22032`) map to `400 invalid_request`, while transient DB outages/timeouts (`08*`, `53*`, `57*`, `25P03`, `40001`, `40003`, `40P01`, `55P03`) map to `503 service_unavailable` and unexpected failures map to `500 internal_error`. `Idempotency-Key` is optional, single-occurrence, `1..128` visible ASCII excluding whitespace and commas (`400 invalid_idempotency_key`). `Content-Type` is handled explicitly without becoming mandatory (omitted/empty allowed, no undocumented `415`; duplicate headers, malformed parameters, and non-UTF-8 `charset` rejected with `400 invalid_request`). Human decision `note` distinguishes omitted (`None`) from explicit `""` and rejects explicit `null`. Engine bounds enforce `connect_timeout=3s`, `pool_timeout=5s`, `lock_timeout=2s`, `statement_timeout=5s`, and `idle_in_transaction_session_timeout=15s`. Because `hide_parameters=True` does not scrub PostgreSQL's own `DETAIL:`/`CONTEXT:` lines, submission DB errors are logged only by exception class and SQLSTATE and re-raised with `from None` alongside static public error messages. Under concurrent submission with invalid references, precedence follows the `READ COMMITTED` committed-key visibility boundary.

**Rationale:** A deterministic order prevents malformed bodies from replaying and lets an exact replay use its existing result. Limits bound parsing work. Client payload evidence would inform different bounds.

**Cost of being wrong:** Clients relying on permissive numeric coercion or unusually large extensions may receive 400. Reference-first ordering can reject a replay before consulting its committed result.

## A9 — List tie-breaking and query errors

**Ambiguity:** §2 defers HTTP behavior to OpenAPI. The list endpoint orders by newest first without specifying how equal timestamps are ordered.

**Decision:** Implemented (M1.2 indexes, M2.1 query/path validators, M2.3 read endpoints). Supporting indexes cover `(created_at DESC, id DESC)`, `(seller_id, created_at DESC, id DESC)`, and `(status, created_at DESC, id DESC)` for deterministic newest-first ordering with `id` tie-breaking. `GET /v1/listings` executes filtering (`seller_id` exact match including `""`, `status` via `ListingStatus`, combined `AND` semantics), ordering (`created_at DESC, id DESC`), and `LIMIT` (`1..100`, default `20`) directly in PostgreSQL, returning `200 {"items": []}` for empty tables, unknown sellers, empty `seller_id`, or non-matching filter combinations. `validate_listing_query_params` ignores unknown query parameters and rejects malformed values or repeated recognized parameters with `400 invalid_query`. `GET /v1/listings/{id}` uses `parse_listing_id` and returns `404 listing_not_found` for both malformed UUID path parameters and missing listings.

**Rationale:** Stable ordering avoids arbitrary changes for equally recent rows. A cursor-pagination requirement would make the tie-breaker part of the cursor design.

**Cost of being wrong:** Timestamp-only ordering can shuffle tied rows between reads. Stricter validation may reject inputs permissive clients previously accepted.

## A10 — Phase results and moderator metadata

**Ambiguity:** §2 says a human approval after automated escalation is valid because the results are “from two different phases.” It also asks GET to report “which rules fired and why.”

**Decision:** Implemented across persistence (M1.2), OpenAPI response schemas (M2.1), read-only query projection (M2.3), pure domain automated reason generation (M3.1), automated moderation persistence (M3.2), and human moderation `HUMAN` reason generation & persistence (M4.1). `listings` stores automated (`automated_outcome`, `automated_reasons`, `automated_decided_at`) and human (`human_outcome`, `human_reasons`, `human_decided_at`) results separately with all-or-nothing phase checks (`ck_listings_automated_result_consistency`, `ck_listings_human_result_consistency`) requiring JSON arrays for reasons. `ListingView` (minimal 14-column read projection) and `ListingRecord` share `derive_current_decision`, which derives `outcome`, `reasons`, and `decided_at` atomically from the human phase when present, else the automated phase, else `None` (never mixing phases and unaffected by publication or expiry). `ListingResponse.from_record`, `ListingAcceptedResponse.from_record`, `DecisionResponse`, `ReasonResponse` (omitting non-nullable `detail` when absent), and `ListingCollectionResponse` project only contract-defined public fields, exclude internal persistence metadata (including `submission_payload`, `idempotency_key`, normalized text, lifecycle timestamps, and retry metadata), and preserve structured `human_reasons` details (`moderator_id` and optional `note`). `domain/moderation.py` generates deterministic, contract-compatible `R1`–`R5`, `DEFAULT`, and `HUMAN` (`build_human_decision_reason`, preserving caller-provided `moderator_id` and omitted vs empty `note`) reasons, while human resolution writes preserve automated phase columns untouched.

**Rationale:** Readers can see why the listing escalated and how it was resolved. A privacy or access-control requirement would change which metadata is public.

**Cost of being wrong:** Replacing the automated result loses escalation context. Public metadata can reveal information that would need filtering under a different privacy policy.

## A11 — Approval, publication, and the HTTP response

**Ambiguity:** §2 labels the committed human approval result “published” and also says “Publication after approval and expiry are lifecycle changes.” It leaves the failure window between those actions unclear.

**Decision:** Closed and implemented across persistence (M1.2), submission/replay (M2.2), automated moderation (M3.2), automated immediate publication and crash recovery (M3.3), and atomic human moderation resolution (M4.1). Human approval and publication commit together in one guarded `READ COMMITTED` transaction: `needs_human -> published` with `human_outcome='approved'`, structured `HUMAN` reason, `human_decided_at=now()`, and `published_at=now()` (never transitioning through `auto_approved` or enqueuing separate publication work). Human rejection is `needs_human -> rejected` with `published_at` remaining `NULL`. HTTP `200` is returned only after confirmed commit; ambiguous commits return `503 service_unavailable` (never a false `200`), after which `GET` reveals the committed result and repeated decisions receive `409 invalid_listing_status`. Automated approval alone uses `pending -> auto_approved` with `automated_outcome='approved'` and no human result, followed after confirmed commit by a separate guarded immediate-publication `READ COMMITTED` transaction (locking only the target row via `FOR UPDATE SKIP LOCKED`, no seller lock, no R1–R5 re-execution, PostgreSQL `now()` for `published_at`, failure metadata reset) and oldest-first worker crash recovery via `ix_listings_publish_recovery` (`recover_next_auto_approved` before `process_next_pending` in each fair worker cycle). Alembic revision `20260101_0002` and SQLAlchemy metadata enforce all nine valid lifecycle snapshots in `ck_listings_lifecycle_matrix` and reject `auto_approved` with `automated_outcome='escalated'` and `human_outcome='approved'`. The nullable unique idempotency key arbitrates simultaneous submissions with PostgreSQL JSONB replay/conflict resolution (M2.2), returning the current human-resolved status on replay. `openapi.yaml` is unchanged.

**Rationale:** The brief requires the human result to be published. Making those writes atomic avoids a misleading human-approval response and removes the human publication failure window, while retaining recovery for automated approvals whose separate publication transaction fails.

**Cost of being wrong:** Atomic human publication can increase lock duration and contention. The cross-row active-identity guarantee remains conditional on every application write path obeying the lock protocol; arbitrary SQL is not covered. There is no unconditional liveness guarantee, no exactly-once evaluation or external-effect guarantee, and restart durability ends with the session volume teardown.

## A12 — Expiry interpretation

**Ambiguity:** §2 shows “published → expired” without setting a duration, enabling policy, or clock.

**Decision:** Implemented in persistence (M1.2) and worker execution (M4.2). `listings` stores `published_at` and `expired_at` without a fixed `expires_at` column, enforces presence by status in `ck_listings_lifecycle_matrix`, and indexes `ix_listings_expiry_candidates` (`(published_at ASC, id ASC) WHERE status = 'published'`). Dynamic TTL is configured via optional `LISTING_TTL_SECONDS` (disabled by default when unset or `""`; positive integer seconds `1..315360000` when enabled; coordinated worker restart applies changes retroactively to remaining `published` listings and never reopens `expired` rows). Each `READ COMMITTED` expiry transaction claims at most one due `published` row (`published_at <= now() - ttl`, `FOR UPDATE SKIP LOCKED`, oldest `published_at ASC, id ASC`), acquires the seller row lock (`FOR NO KEY UPDATE NOWAIT`, preserving target-then-seller lock order), rechecks status, retry eligibility, `retry_generation`, and TTL eligibility against PostgreSQL `clock_timestamp()`, and atomically sets `status='expired'` and `expired_at=clock_timestamp()` while resetting failure metadata and preserving all decision/publication/idempotency fields. A `published` listing remains an active R3 duplicate until expiry commits. Because both automated publication (M3.3) and atomic human approval (M4.1) populate `published_at` via PostgreSQL `now()` (transaction start time), and individual per-statement `lock_timeout` bounds (2 s) do not establish a total transaction-duration bound, `published_at` can precede commit wall-clock time by the transaction's total elapsed duration, making a listing eligible for expiry correspondingly earlier than commit wall-clock time.

**Rationale:** A single clock and shared configuration prevent workers from disagreeing on eligibility. A product retention SLA or grandfathering requirement could justify fixed per-listing deadlines.

**Cost of being wrong:** With TTL disabled, listings do not expire automatically. When enabled, policy changes can affect existing published listings.

## A13 — Storage topology and restart scope

**Ambiguity:** §3.2 makes durability across process restart optional and asks for the supported “storage/worker topology.”

**Decision:** Implemented foundation and listing schema (M1.1–M1.2); planned API/worker execution. Use one PostgreSQL 17 instance per Compose session. The 26-column `listings` row carries public state, phase results, and retry metadata with no separate jobs or history tables (Alembic `20260101_0002`). Committed rows survive worker restarts and API/worker restarts that retain the database volume. A fresh `make run` creates a fresh session and normal teardown removes the old volume.

**Rationale:** One database can arbitrate claims and commit results without coordinating a separate queue. Session isolation provides reproducible runs. Production retention and independent queue scaling would change this design.

**Cost of being wrong:** Ending the session loses its listings and idempotency keys. Loading the database with both queue and query work may require indexing or a separate scheduler at greater scale.

## A14 — Fair scheduling and lock contention

**Ambiguity:** §2 says leaving “healthy, accepted work unprocessed indefinitely” fails the worker requirement, without mandating worker count or contention behavior.

**Decision:** Implemented across publish recovery, pending moderation, human approval, and dynamic-TTL expiry (M3.2–M3.3, M4.1–M4.2). `ModerationWorkerPool` runs two concurrent worker slots (`WORKER_CONCURRENCY=2`, dedicated pool `pool_size=2, max_overflow=0`, 200 ms idle poll). Each slot cycle attempts at most one oldest-first `auto_approved` publication recovery pass (`ORDER BY created_at ASC, id ASC`, `FOR UPDATE SKIP LOCKED`), followed by at most one oldest-first pending moderation pass (`ORDER BY created_at ASC, id ASC`, `FOR UPDATE SKIP LOCKED`), followed by at most one oldest-published-first `published -> expired` pass (`ORDER BY published_at ASC, id ASC`, `FOR UPDATE SKIP LOCKED`) when `LISTING_TTL_SECONDS` is enabled (skipped when disabled), checking `stop_event` between passes and sleeping only when all enabled passes are `IDLE` so no work class starves another and due retries are never starved behind newer fresh rows. After R1 clears, worker moderation and expiry seller locks use `FOR NO KEY UPDATE NOWAIT`; contention rolls back and defers `next_attempt_at` by 100–300 ms using PostgreSQL time without charging the failure budget. Publication locks only the target listing row without acquiring a seller lock. Human approval uses bounded blocking `FOR NO KEY UPDATE` on the seller row (respecting the 2 s session `lock_timeout`, mapping timeouts to `503 service_unavailable` without mutating the listing), while human rejection skips seller locking entirely.

**Rationale:** A fair cycle prevents a busy work class from monopolizing the loop. Brief deferral lets other sellers progress. Workload and latency measurements would inform worker count and tuning.

**Cost of being wrong:** A fixed cycle can favor fairness over throughput. Repeated contention on a hot seller can still delay its work. Blocking workers could stall unrelated sellers.

## A15 — Failure budget and operator recovery

**Ambiguity:** §2 says an attempt that fails before commit “may be retried” and asks how incomplete evaluation is retried or brought to an operator. It does not define a budget.

**Decision:** M5.1 uses a persistent five-failure budget independently for pending moderation, automated publication (immediate or recovery), and published expiry. Only explicit confirmed item-specific fact failures (ModerationFactError) after an identified claim consume budget. Invalid global banned-keyword facts are systemic DatabaseInternalError, not a charge against whichever listing was claimed. Database unavailable, transient errors, deadlocks, other database errors, and unexpected programming exceptions propagate without item mutation to sanitized worker-level 1-30 second exponential backoff. Business rejection/escalation is successful processing. Seller NOWAIT contention rolls back and defers 100-300 ms without charging a failure.

After processing rollback releases its connection, a separate transaction atomically increments failure_count using PostgreSQL time, records the static code invalid_item_facts and last_failed_at, and schedules 1/2/4/8 seconds after failures 1-4. Failure 5 sets processing_blocked_at and clears next_attempt_at; business status and decisions remain unchanged. Guarded updates check the ID, phase/lifecycle, generation, unblocked state, due schedule, observed failure count and exact observed schedule; expiry additionally checks current TTL eligibility. Service contention deferrals carry the same observation guards. Successful phase transitions clear failure metadata. All claims exclude blocked work; blocked active rows remain R3 duplicates.

The internal argparse CLI inspects at most 100 blocked rows in (blocked timestamp, UUID) order (default 20). Requeue locks the target, accepts only blocked pending/auto_approved/published rows, clears the five retry fields and failure_count, and increments retry_generation in PostgreSQL. It does not change decisions, status, lifecycle timestamps or idempotency data. Published requeue is allowed even with TTL disabled/not due: normal worker eligibility still decides whether expiry runs. Concurrent requeues cannot both succeed for the same blocked generation. No administrative HTTP endpoint is added.

Persisted status resolves ambiguous processing commits on the next normal pass: a committed transition is never charged as a rollback failure. An ambiguous failure-recording or requeue commit propagates an error; the operator checks persisted state before retrying. Recording uses compare-and-set against the observation, preventing a repeated recorder from charging the same observation twice, but does not guarantee exactly-once accounting across arbitrary crashes. A crash after rollback but before recording loses that charge; overlapping rolled-back attempts with the same observation may be coalesced. Retry state survives worker/process restart only while the session volume exists.

**Rationale:** Separate recording preserves complete rollback and lets it verify freshness. I replaced the savepoint proposal for that reason. Production failure patterns and on-call expectations would inform the budget.

**Cost of being wrong:** A crash between transactions can leave a failure uncounted. Counting infrastructure errors instead could exhaust healthy work during an outage. Operator recovery adds an explicit operational step.

## A16 — Bootstrap and probe semantics

**Ambiguity:** §2 says seed data “must be loaded at startup” and asks what each health endpoint reports, without specifying write ownership or probe dependencies.

**Decision:** Implemented. A dedicated bootstrap validates seed, runs migrations, and atomically upserts reference rows and the readiness marker. Seed values win per key and unrelated rows survive. Liveness measures whether the API answers. Readiness checks the database and bootstrap marker. Separate worker diagnostics are planned.

**Rationale:** One startup owner avoids duplicate migrations and keeps seed handling out of request processing. Worker health is a separate concern because reads can still succeed during a worker outage.

**Cost of being wrong:** If readiness is expected to guarantee moderation throughput, it can report success while a worker is unavailable. Full replacement of reference tables could erase unrelated rows.
