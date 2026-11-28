# Assumptions

This log records ambiguities in the exercise, the implemented decisions, and their consequences. [openapi.yaml](openapi.yaml) remains the authoritative HTTP contract; implementation details live in [ARCHITECTURE.md](ARCHITECTURE.md).

## A1 — Trusted sellers and mandatory rejection

**Ambiguity:** R1 and R3 say rejection is mandatory, while R4 says trusted sellers bypass moderation.
**Decision:** Evaluate R1 first, then R3, then R4 (`trust_score >= 80`); trusted sellers bypass only R2 and R5, including when unverified.
**Rationale:** This preserves explicit prohibited-content and duplicate protections while giving trust a meaningful bypass.
**Cost of being wrong:** An absolute R4 interpretation would publish listings this design rejects.

## A2 — Draft and submission

**Ambiguity:** The lifecycle shows `draft`, but the API returns `pending` and has no draft status.
**Decision:** POST commits `pending` and returns `202`; no draft is stored.
**Rationale:** The HTTP contract defines when this service takes ownership.
**Cost of being wrong:** Clients needing server-side drafts must keep them elsewhere.

## A3 — Active duplicate identity

**Ambiguity:** The brief does not define “active” or “same.”
**Decision:** Same seller, category, exact integer price, and NFC/casefold/whitespace-normalized title and description. `auto_approved` and `published` are active. Application transactions use a fresh ordinary lookup after the documented seller lock; no candidate row lock or `SKIP LOCKED` is used for R3.
**Rationale:** This catches formatting variants and protects approved inventory.
**Cost of being wrong:** A broader match could reject intentional variants; a narrower one could allow duplicates.

## A4 — Human approval and duplicate arbitration

**Ambiguity:** The brief does not say whether a moderator may override a new duplicate.
**Decision:** Human approval rechecks R3 in one transaction after locking the target then seller. An active duplicate returns `409`; rejection skips seller locking and duplicate lookup.
**Rationale:** Worker and moderator approvals share the same inventory invariant.
**Cost of being wrong:** A moderator cannot override a conflict until it clears.

## A5 — Keyword matching

**Ambiguity:** R1 specifies case-insensitive word boundaries but not Unicode normalization or obfuscation.
**Decision:** Normalize with NFKC/casefold/whitespace collapse, support bounded hyphen/dotted forms and explicit Vietnamese seed aliases, and retain deterministic reasons. Do not use global accent stripping, fuzzy matching, leetspeak, or homoglyph detection.
**Rationale:** The bounded policy is reproducible and avoids false positives in legitimate Vietnamese text.
**Cost of being wrong:** Some obfuscated terms are missed; broader matching could reject legitimate text.

## A6 — Price boundaries and combined escalation

**Ambiguity:** R2 uses strict inequalities and R5 can independently escalate an unverified seller.
**Decision:** Use exact integer arithmetic; equality at 3x or one-third does not fire R2. After R1/R3 clear and R4 does not apply, retain both R2 and R5 reasons in deterministic order.
**Rationale:** Exact arithmetic follows the brief and preserves useful moderator context.
**Cost of being wrong:** Inclusive thresholds would escalate more listings.

## A7 — Idempotency identity and lifetime

**Ambiguity:** Key scope, equality, and lifetime are not fully specified.
**Decision:** The optional key is global, case-sensitive, unique for the listing lifetime, and compared by PostgreSQL JSONB equality including unknown fields. Equal replay returns the current status; changed payload returns `409`. Ambiguous keyed commits converge safely on retry; unkeyed ambiguous commits can duplicate.
**Rationale:** Global uniqueness is simple without caller authentication, and JSON equality ignores harmless formatting.
**Cost of being wrong:** Independent tenants reusing a key could collide.

## A8 — Validation precedence and limits

**Ambiguity:** The contract does not order every validation or define parser limits.
**Decision:** Validate transport/header/strict JSON/schema, JSONB representability, committed idempotency replay, references, then insert atomically. Enforce 1 MiB bodies, depth 64, unique keys, strict UTF-8, no NUL/unpaired surrogates/nonfinite values, signed-int64 prices, and bounded database timeouts. Errors are static and sanitized.
**Rationale:** Deterministic ordering prevents malformed input from replaying and bounds parser/database work.
**Cost of being wrong:** Permissive clients or unusually large extensions may receive `400`.

## A9 — Listing reads

**Ambiguity:** Newest-first ordering does not define ties or all query errors.
**Decision:** Use `created_at DESC, id DESC`, exact optional filters, default limit 20, limits 1–100, ignore unknown query parameters, and reject malformed or repeated recognized parameters. Missing or malformed IDs map to `404 listing_not_found`.
**Rationale:** Stable ordering makes repeated reads predictable.
**Cost of being wrong:** Clients expecting permissive coercion may receive `400`.

## A10 — Phase results and explainability

**Ambiguity:** Human resolution follows automated escalation, but GET must explain the result.
**Decision:** Store automated and human results separately with all-or-nothing consistency checks. The current decision projects the human phase when present, otherwise automated; public responses exclude idempotency, normalized text, lifecycle, and retry metadata while retaining structured reasons and moderator details.
**Rationale:** Reviewers can see both the applied outcome and why it occurred without exposing internal metadata.
**Cost of being wrong:** A future privacy policy may require filtering moderator details.

## A11 — Approval and publication

**Ambiguity:** Human approval is described as `published`, while publication is also called a later lifecycle change.
**Decision:** Human approval commits `needs_human -> published`, the `HUMAN` reason, and `published_at` atomically. Automated approval commits `pending -> auto_approved`, then a separate guarded publication transaction recovers after worker crashes. `openapi.yaml` is unchanged.
**Rationale:** Atomic human publication avoids a misleading approval response; separate automated publication keeps crash recovery explicit.
**Cost of being wrong:** Atomic human publication can increase lock duration; automated publication retains a small separate-transaction window.

## A12 — Expiry

**Ambiguity:** The lifecycle shows `published -> expired` without a duration or clock.
**Decision:** Optional positive `LISTING_TTL_SECONDS` enables expiry based on PostgreSQL time and `published_at`; unset means no automatic expiry. Expiry uses target-then-seller locking, rechecks eligibility, and preserves decision fields.
**Rationale:** One database clock keeps workers consistent.
**Cost of being wrong:** Enabling TTL later affects existing published listings.

## A13 — Storage and restart scope

**Ambiguity:** Durability across process restart and topology are optional.
**Decision:** One PostgreSQL 17 instance and the listing row as the work item are supported per Compose session. Rows survive API/worker restarts that retain the volume; normal `make run` teardown removes the session volume.
**Rationale:** One database gives a single arbiter for claims, locks, and decisions.
**Cost of being wrong:** Production retention or scale may need a durable volume, queue, or separate scheduler.

## A14 — Fair scheduling and contention

**Ambiguity:** The worker must not leave healthy accepted work indefinitely, but worker count and contention behavior are unspecified.
**Decision:** Two worker slots run a fair oldest-first cycle for publication recovery, pending moderation, and optional expiry. Seller contention rolls back and defers briefly without consuming the failure budget; publication locks only its target.
**Rationale:** A bounded cycle prevents one work class from starving another.
**Cost of being wrong:** Fairness can trade throughput for progress on hot sellers.

## A15 — Failure budget and operator recovery

**Ambiguity:** Retries are allowed but no retry budget or operator path is defined.
**Decision:** Confirmed item-specific fact failures use a persistent five-failure budget with 1/2/4/8-second delays, then block the phase. Infrastructure and programming failures use worker backoff; seller contention is a non-charging deferral. A guarded CLI inspects and requeues blocked work without changing business decisions.
**Rationale:** Item failures become actionable without exhausting healthy work during an outage.
**Cost of being wrong:** A crash between rollback and recording can lose a failure charge; operator recovery is explicit.

## A16 — Bootstrap and probes

**Ambiguity:** Seed ownership and the meanings of liveness/readiness are not fully specified.
**Decision:** Bootstrap validates seeds, runs migrations, atomically upserts reference data, and writes a readiness marker. `/livez` reports that the API answers; `/readyz` checks PostgreSQL and the marker. Worker health is reported separately through logs and the operator CLI.
**Rationale:** One startup owner avoids duplicate initialization and keeps API readiness distinct from worker throughput.
**Cost of being wrong:** Readiness can remain healthy while the worker is unavailable.
