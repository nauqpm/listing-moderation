# Assumptions

This log records exercise ambiguities, the decisions I made, and their consequences. [openapi.yaml](openapi.yaml) remains the authoritative HTTP contract. Implementation details and operational defaults live in [ARCHITECTURE.md](ARCHITECTURE.md). Planned decisions are marked explicitly.

## A1 — Trusted sellers and mandatory rejection

**Ambiguity:** §2 says R1 matches are “always rejected,” R3 rejects a listing when the seller already has the same active listing, and R4 “bypasses moderation entirely.”

**Decision:** Planned. Run R1 and, if clear, R3 before applying R4. Trust at or above 80 bypasses R2 and R5 only.

**Rationale:** Preserve the explicit rejection guarantees while giving trust a meaningful bypass. A product policy that explicitly exempts trusted sellers from prohibited content or duplicates would change this choice.

**Cost of being wrong:** An absolute-R4 interpretation would publish trusted listings this design rejects. Putting R4 first would permit prohibited or duplicate listings.

## A2 — Draft and submission

**Ambiguity:** §2 draws “draft” before “pending,” but says POST returns “202 Accepted” with status “pending.” The OpenAPI status enum has no draft.

**Decision:** Planned. Submission creates a pending listing directly. There is no draft endpoint or stored draft.

**Rationale:** The HTTP contract defines the point where this service takes ownership. A separate draft editor or resumable submission requirement would justify persistent drafts.

**Cost of being wrong:** Clients needing server-side drafts must keep drafts elsewhere or wait for a new API.

## A3 — What counts as the same active listing

**Ambiguity:** §2 says “another active listing that is the same as this one” without defining active or same.

**Decision:** Implemented in persistence (M1.2); planned for R3 evaluation. Match seller, category, exact integer price, and title/description normalized using NFC, Unicode lowercase, NFC again, and collapsed Unicode whitespace (`normalize_duplicate_text` and `DuplicateIdentity` in `domain/listings.py`). `normalized_title` and `normalized_description` use `COLLATE "C"`, while `seller_id` and `category_id` retain the deterministic default collation matching `sellers.id` and `categories.id`. Active means `auto_approved` or `published`, indexed via `ix_listings_active_duplicate_candidates` (`WHERE status IN ('auto_approved', 'published')`) without schema-level uniqueness so application transactions arbitrate duplicates and exclude the candidate itself.

**Rationale:** This catches formatting variants and protects approved inventory during publication. Product examples of edits that should count as the same listing would guide wider matching.

**Cost of being wrong:** A narrower definition allows duplicate visibility. A broader definition could reject intentional variants or listings still under review.

## A4 — Duplicate arbitration after human escalation

**Ambiguity:** §2 limits human resolution to “a listing in needs_human” and requires one winner for concurrent human decisions. It does not say whether a moderator can override R3.

**Decision:** Planned. Recheck R3 for human approval. Acquire the target listing lock first and then the seller lock under READ COMMITTED. Query active duplicates again after acquiring the seller lock. Return 409 and leave the listing unchanged if a duplicate wins first.

**Rationale:** Another listing can become active while review is pending. The same approval invariant should hold for worker and moderator. An explicit moderator override policy would change the decision.

**Cost of being wrong:** If review is meant to override duplicates, a moderator cannot approve until the conflict clears. Seller-level locking also serializes unrelated approvals for a busy seller.

## A5 — Keyword matching beyond case

**Ambiguity:** §2 requires a “case-insensitive, word-boundary match,” without prescribing Unicode normalization or obfuscation handling.

**Decision:** Planned. Match literal terms in title and description with NFKC, casefolding, and whitespace normalization. Support explicit Vietnamese aliases and limited hyphen/dotted variants. Report all distinct original matched terms. Exclude fuzzy matching and global accent stripping.

**Rationale:** A bounded normalization policy keeps rejection reasons reproducible. A labeled corpus of missed matches and false positives would justify expanding it.

**Cost of being wrong:** Literal-only matching can miss simple variants. Broad accent stripping can reject legitimate Vietnamese words.

## A6 — Price boundaries and combined escalation

**Ambiguity:** §2 says “more than 3× or less than one-third” for R2 and independently sends unverified sellers to review under R5.

**Decision:** Planned. Use exact integer comparisons: price > 3 × median or 3 × price < median. Equality does not fire R2. After rejection gates clear and R4 does not apply, evaluate both escalation rules and retain both reasons when they fire.

**Rationale:** Exact arithmetic follows the strict inequalities and avoids rounding at the boundaries. Evaluating both rules gives the moderator useful context.

**Cost of being wrong:** Inclusive thresholds would escalate additional listings. Returning only the first reason would hide a second valid reason.

## A7 — Idempotency identity and lifetime

**Ambiguity:** §2 says “two requests ... with the same key must produce exactly one listing.” OpenAPI distinguishes a replay from reuse with a different body but leaves key scope and equality open.

**Decision:** Implemented in persistence (M1.2) and HTTP header/payload capture (M2.1); planned for submission lookup/replay (M2.2). `listings` stores an optional global, case-sensitive `idempotency_key` (`VARCHAR(128) COLLATE "C"`, uniquely constrained with PostgreSQL `NULLS DISTINCT` so multiple SQL `NULL` rows are allowed) paired with `submission_payload` (`JSONB`, required to be a JSON object iff the key is present via `ck_listings_idempotency_consistency`). M2.1 implements strict single-header `Idempotency-Key` validation (`1..128` visible ASCII excluding whitespace and commas, case-preserving, rejecting duplicate headers with `400 invalid_idempotency_key`) and retains lossless raw validated JSON text plus unknown fields (`ValidatedListingRequest.raw_json` / `.payload`) without float conversion. PostgreSQL JSONB equality (key-order insensitive, array-order sensitive, type-distinct, large-integer exact when avoiding float conversion, and `1 == 1.0`) is verified against PostgreSQL 17. Key lookup, reservation, replay `200`, and conflict `409` remain planned for M2.2.

**Rationale:** Global uniqueness fits the API without caller authentication. JSON equality tolerates formatting changes and detects altered extension data. Separate tenant identities or a defined replay window would justify a different scope.

**Cost of being wrong:** Clients reusing keys across logical namespaces can collide. Comparing raw bytes would reject harmless formatting changes, while comparing known fields only can miss changed intent.

## A8 — Validation precedence and transport limits

**Ambiguity:** §2 calls OpenAPI “normative where it speaks and extensible where it does not.” The contract distinguishes invalid bodies, key conflicts, and unknown references without ordering all checks or specifying every parser limit.

**Decision:** Implemented for inbound HTTP parsing and validation (M2.1); idempotency/reference orchestration planned for M2.2. Validate JSON and schema first, resolve idempotency second, and verify references before a new insert. Accept strict UTF-8 top-level JSON objects within 1 MiB (enforced incrementally while streaming, returning `413 payload_too_large`) and nesting depth 64 (root object = depth 1). Reject duplicate keys (including escaped equivalents), NUL (`\x00` / `\u0000`), unpaired surrogates, and nonfinite values (`NaN`, `Infinity`). `price_vnd` requires a lexical JSON integer within signed int64 (`0..9223372036854775807`); unknown fields are preserved losslessly without float conversion, leaving PostgreSQL-specific JSONB representability validation to M2.2. `Idempotency-Key` is optional, single-occurrence, `1..128` visible ASCII excluding whitespace and commas (`400 invalid_idempotency_key`). `Content-Type` is handled explicitly without becoming mandatory (omitted/empty allowed, no undocumented `415`; duplicate headers, malformed parameters, and non-UTF-8 `charset` rejected with `400 invalid_request`). Human decision `note` distinguishes omitted (`None`) from explicit `""` and rejects explicit `null`. Public errors use the uniform `{"error": {"code", "message"}}` envelope without leaking raw inputs, SQL details, or internal exceptions.

**Rationale:** A deterministic order prevents malformed bodies from replaying and lets an exact replay use its existing result. Limits bound parsing work. Client payload evidence would inform different bounds.

**Cost of being wrong:** Clients relying on permissive numeric coercion or unusually large extensions may receive 400. Reference-first ordering can reject a replay before consulting its committed result.

## A9 — List tie-breaking and query errors

**Ambiguity:** §2 defers HTTP behavior to OpenAPI. The list endpoint orders by newest first without specifying how equal timestamps are ordered.

**Decision:** Implemented in persistence indexes (M1.2) and HTTP query/path validators (M2.1); endpoint execution planned for M2.2. Supporting indexes cover `(created_at DESC, id DESC)`, `(seller_id, created_at DESC, id DESC)`, and `(status, created_at DESC, id DESC)` for deterministic newest-first ordering with `id` tie-breaking. `validate_listing_query_params` accepts optional `seller_id` (including `""`), optional `status` matching `ListingStatus`, and optional `limit` (default `20`, strict integer `1..100`), ignores unknown query parameters, and rejects malformed values or repeated recognized parameters with `400 invalid_query`. `parse_listing_id` maps malformed UUID path parameters to `404 listing_not_found`.

**Rationale:** Stable ordering avoids arbitrary changes for equally recent rows. A cursor-pagination requirement would make the tie-breaker part of the cursor design.

**Cost of being wrong:** Timestamp-only ordering can shuffle tied rows between reads. Stricter validation may reject inputs permissive clients previously accepted.

## A10 — Phase results and moderator metadata

**Ambiguity:** §2 says a human approval after automated escalation is valid because the results are “from two different phases.” It also asks GET to report “which rules fired and why.”

**Decision:** Implemented in persistence (M1.2) and OpenAPI response schemas (M2.1); endpoint projection and reason generation planned for M2.2+. `listings` stores automated (`automated_outcome`, `automated_reasons`, `automated_decided_at`) and human (`human_outcome`, `human_reasons`, `human_decided_at`) results separately with all-or-nothing phase checks (`ck_listings_automated_result_consistency`, `ck_listings_human_result_consistency`) requiring JSON arrays for reasons. `ListingRecord` derives current decision and `decided_at` from the human result when present, else automated. `ListingResponse.from_record`, `ListingAcceptedResponse.from_record`, `DecisionResponse`, `ReasonResponse` (omitting `detail` when absent), and `ListingCollectionResponse` project only contract-defined public fields and exclude internal persistence metadata. Moderator ID and optional note belong inside structured `human_reasons` details; public route wiring and `DEFAULT`/`HUMAN` reason generation remain planned.

**Rationale:** Readers can see why the listing escalated and how it was resolved. A privacy or access-control requirement would change which metadata is public.

**Cost of being wrong:** Replacing the automated result loses escalation context. Public metadata can reveal information that would need filtering under a different privacy policy.

## A11 — Approval, publication, and the HTTP response

**Ambiguity:** §2 labels the committed human approval result “published” and also says “Publication after approval and expiry are lifecycle changes.” It leaves the failure window between those actions unclear.

**Decision:** Closed (persistence implemented in M1.2; human-decision and worker write paths planned). Human approval and publication are one atomic database transaction: `needs_human -> published` with the human result (`human_outcome='approved'`, `human_reasons`, `human_decided_at`, and `published_at` committed together). Human rejection is `needs_human -> rejected`. Automated approval alone uses `pending -> auto_approved` with `automated_outcome='approved'` and no human result, followed by a separate guarded immediate-publication transaction with worker recovery via `ix_listings_publish_recovery`. Alembic revision `20260101_0002` and SQLAlchemy metadata enforce all nine valid lifecycle snapshots in `ck_listings_lifecycle_matrix` and reject `auto_approved` with `automated_outcome='escalated'` and `human_outcome='approved'`. The nullable unique idempotency key arbitrates simultaneous submissions; replay logic is future work. `openapi.yaml` is unchanged.

**Rationale:** The brief requires the human result to be published. Making those writes atomic avoids a misleading human-approval response and removes the human publication failure window, while retaining recovery for automated approvals whose separate publication transaction fails.

**Cost of being wrong:** Atomic human publication can increase lock duration and contention. The cross-row active-identity guarantee remains conditional on every application write path obeying the lock protocol; arbitrary SQL is not covered. There is no unconditional liveness guarantee, no exactly-once evaluation or external-effect guarantee, and restart durability ends with the session volume teardown.

## A12 — Expiry interpretation

**Ambiguity:** §2 shows “published → expired” without setting a duration, enabling policy, or clock.

**Decision:** Implemented in persistence (M1.2); planned for worker execution. `listings` stores `published_at` and `expired_at` without a fixed `expires_at` column, enforces presence by status in `ck_listings_lifecycle_matrix`, and indexes `ix_listings_expiry_candidates` (`(published_at ASC, id ASC) WHERE status = 'published'`) so future expiry queries compare `published_at` against PostgreSQL database time. Dynamic TTL remains disabled by default and worker execution is planned.

**Rationale:** A single clock and shared configuration prevent workers from disagreeing on eligibility. A product retention SLA or grandfathering requirement could justify fixed per-listing deadlines.

**Cost of being wrong:** With TTL disabled, listings do not expire automatically. When enabled, policy changes can affect existing published listings.

## A13 — Storage topology and restart scope

**Ambiguity:** §3.2 makes durability across process restart optional and asks for the supported “storage/worker topology.”

**Decision:** Implemented foundation and listing schema (M1.1–M1.2); planned API/worker execution. Use one PostgreSQL 17 instance per Compose session. The 26-column `listings` row carries public state, phase results, and retry metadata with no separate jobs or history tables (Alembic `20260101_0002`). Committed rows survive worker restarts and API/worker restarts that retain the database volume. A fresh `make run` creates a fresh session and normal teardown removes the old volume.

**Rationale:** One database can arbitrate claims and commit results without coordinating a separate queue. Session isolation provides reproducible runs. Production retention and independent queue scaling would change this design.

**Cost of being wrong:** Ending the session loses its listings and idempotency keys. Loading the database with both queue and query work may require indexing or a separate scheduler at greater scale.

## A14 — Fair scheduling and lock contention

**Ambiguity:** §2 says leaving “healthy, accepted work unprocessed indefinitely” fails the worker requirement, without mandating worker count or contention behavior.

**Decision:** Planned. Target two workers. Each cycle attempts one publish recovery, one pending item, and one expiry item. Claim listing rows using SKIP LOCKED. Seller lock contention uses NOWAIT and 100–300 ms deferral without charging the failure budget. Human decisions use bounded blocking.

**Rationale:** A fair cycle prevents a busy work class from monopolizing the loop. Brief deferral lets other sellers progress. Workload and latency measurements would inform worker count and tuning.

**Cost of being wrong:** A fixed cycle can favor fairness over throughput. Repeated contention on a hot seller can still delay its work. Blocking workers could stall unrelated sellers.

## A15 — Failure budget and operator recovery

**Ambiguity:** §2 says an attempt that fails before commit “may be retried” and asks how incomplete evaluation is retried or brought to an operator. It does not define a budget.

**Decision:** Retry metadata schema implemented (M1.2); worker failure handling and operator recovery planned. `listings` stores `failure_count`, `next_attempt_at`, `last_error_code`, `last_failed_at`, `processing_blocked_at`, and `retry_generation` (reserved for stale-write guards after requeue) with nonnegative counter checks and `ix_listings_pending_work` (`(next_attempt_at ASC NULLS FIRST, created_at ASC, id ASC) WHERE status = 'pending' AND processing_blocked_at IS NULL`). Rolling back failed evaluation before recording eligible failures in a separate guarded transaction (capped at five, excluding lock/deadlock/DB errors) and operator inspection/requeue commands remain planned.

**Rationale:** Separate recording preserves complete rollback and lets it verify freshness. I replaced the savepoint proposal for that reason. Production failure patterns and on-call expectations would inform the budget.

**Cost of being wrong:** A crash between transactions can leave a failure uncounted. Counting infrastructure errors instead could exhaust healthy work during an outage. Operator recovery adds an explicit operational step.

## A16 — Bootstrap and probe semantics

**Ambiguity:** §2 says seed data “must be loaded at startup” and asks what each health endpoint reports, without specifying write ownership or probe dependencies.

**Decision:** Implemented. A dedicated bootstrap validates seed, runs migrations, and atomically upserts reference rows and the readiness marker. Seed values win per key and unrelated rows survive. Liveness measures whether the API answers. Readiness checks the database and bootstrap marker. Separate worker diagnostics are planned.

**Rationale:** One startup owner avoids duplicate migrations and keeps seed handling out of request processing. Worker health is a separate concern because reads can still succeed during a worker outage.

**Cost of being wrong:** If readiness is expected to guarantee moderation throughput, it can report success while a worker is unavailable. Full replacement of reference tables could erase unrelated rows.
