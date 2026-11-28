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

**Decision:** Planned. Match seller, category, exact integer price, and title/description normalized using NFC, lowercase, NFC again, and collapsed whitespace. Active means auto_approved or published. Exclude the candidate itself.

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

**Decision:** Planned. Use an optional global case-sensitive Idempotency-Key, uniquely reserved on commit for the lifetime of the listing. Compare the full parsed request as JSONB, including unknown fields, and retain it only for keyed requests. Equal replay returns 200 with current status. A different body returns 409. An unkeyed request can create a new listing.

**Rationale:** Global uniqueness fits the API without caller authentication. JSON equality tolerates formatting changes and detects altered extension data. Separate tenant identities or a defined replay window would justify a different scope.

**Cost of being wrong:** Clients reusing keys across logical namespaces can collide. Comparing raw bytes would reject harmless formatting changes, while comparing known fields only can miss changed intent.

## A8 — Validation precedence and transport limits

**Ambiguity:** §2 calls OpenAPI “normative where it speaks and extensible where it does not.” The contract distinguishes invalid bodies, key conflicts, and unknown references without ordering all checks or specifying every parser limit.

**Decision:** Planned. Validate JSON and schema first, resolve idempotency second, and verify references before a new insert. Accept UTF-8 within 1 MiB and depth 64. Reject duplicate keys, NUL, lone surrogates, and nonfinite values. Integer fields require lexical int64 integers. Keys are ASCII, at most 128 characters, and exclude whitespace and commas. Preserve contract response shapes and use its error envelope.

**Rationale:** A deterministic order prevents malformed bodies from replaying and lets an exact replay use its existing result. Limits bound parsing work. Client payload evidence would inform different bounds.

**Cost of being wrong:** Clients relying on permissive numeric coercion or unusually large extensions may receive 400. Reference-first ordering can reject a replay before consulting its committed result.

## A9 — List tie-breaking and query errors

**Ambiguity:** §2 defers HTTP behavior to OpenAPI. The list endpoint orders by newest first without specifying how equal timestamps are ordered.

**Decision:** Planned. Validate the supported query filters and limit. Order by creation time descending with a deterministic ID tie-breaker.

**Rationale:** Stable ordering avoids arbitrary changes for equally recent rows. A cursor-pagination requirement would make the tie-breaker part of the cursor design.

**Cost of being wrong:** Timestamp-only ordering can shuffle tied rows between reads. Stricter validation may reject inputs permissive clients previously accepted.

## A10 — Phase results and moderator metadata

**Ambiguity:** §2 says a human approval after automated escalation is valid because the results are “from two different phases.” It also asks GET to report “which rules fired and why.”

**Decision:** Planned. Keep one automated result and one human result on the listing. Preserve structured reasons and use the agreed DEFAULT/HUMAN markers. Expose moderator ID and note in the public human result as compatible additions to the response contract.

**Rationale:** Readers can see why the listing escalated and how it was resolved. A privacy or access-control requirement would change which metadata is public.

**Cost of being wrong:** Replacing the automated result loses escalation context. Public metadata can reveal information that would need filtering under a different privacy policy.

## A11 — Approval, publication, and the HTTP response

**Ambiguity:** §2 labels the committed human approval result “published” and also says “Publication after approval and expiry are lifecycle changes.” It leaves the failure window between those actions unclear.

**Decision:** Planned. Commit the moderation result and its corresponding stored state consistently. Attempt publication immediately in a separate transaction, and recover committed unpublished approvals through the worker. A successful human approval response must represent the actual committed state and honor the published outcome defined by the brief. The precise HTTP treatment of a commit followed by failed publication remains a design question to settle before implementing the endpoint.

**Rationale:** Independent transactions retain an approval if publication fails, and make recovery possible. An explicit requirement for synchronous atomic visibility would favor combining the writes for human approval.

**Cost of being wrong:** Separate commits create a window where approval is durable and the listing is not yet visible. A success response that invents a published state would mislead clients, and retries must not apply a second human result.

## A12 — Expiry interpretation

**Ambiguity:** §2 shows “published → expired” without setting a duration, enabling policy, or clock.

**Decision:** Planned. Expiry applies by status using database time. Dynamic TTL is disabled by default and changes require a coordinated restart. Avoid a fixed expires_at column.

**Rationale:** A single clock and shared configuration prevent workers from disagreeing on eligibility. A product retention SLA or grandfathering requirement could justify fixed per-listing deadlines.

**Cost of being wrong:** With TTL disabled, listings do not expire automatically. When enabled, policy changes can affect existing published listings.

## A13 — Storage topology and restart scope

**Ambiguity:** §3.2 makes durability across process restart optional and asks for the supported “storage/worker topology.”

**Decision:** Implemented foundation and planned listing behavior. Use one PostgreSQL instance per Compose session. The listing row will carry work state and results, with no separate jobs or history tables. Committed rows survive worker restarts and API/worker restarts that retain the database volume. A fresh make run creates a fresh session and normal teardown removes the old volume.

**Rationale:** One database can arbitrate claims and commit results without coordinating a separate queue. Session isolation provides reproducible runs. Production retention and independent queue scaling would change this design.

**Cost of being wrong:** Ending the session loses its listings and idempotency keys. Loading the database with both queue and query work may require indexing or a separate scheduler at greater scale.

## A14 — Fair scheduling and lock contention

**Ambiguity:** §2 says leaving “healthy, accepted work unprocessed indefinitely” fails the worker requirement, without mandating worker count or contention behavior.

**Decision:** Planned. Target two workers. Each cycle attempts one publish recovery, one pending item, and one expiry item. Claim listing rows using SKIP LOCKED. Seller lock contention uses NOWAIT and 100–300 ms deferral without charging the failure budget. Human decisions use bounded blocking.

**Rationale:** A fair cycle prevents a busy work class from monopolizing the loop. Brief deferral lets other sellers progress. Workload and latency measurements would inform worker count and tuning.

**Cost of being wrong:** A fixed cycle can favor fairness over throughput. Repeated contention on a hot seller can still delay its work. Blocking workers could stall unrelated sellers.

## A15 — Failure budget and operator recovery

**Ambiguity:** §2 says an attempt that fails before commit “may be retried” and asks how incomplete evaluation is retried or brought to an operator. It does not define a budget.

**Decision:** Planned. Roll back failed evaluation first, then atomically count eligible failures in a separate transaction guarded by expected status and proposed retry_generation. Cap eligible failures at five. Exclude lock contention, deadlocks, and database errors. Provide internal inspection and guarded requeue.

**Rationale:** Separate recording preserves complete rollback and lets it verify freshness. I replaced the savepoint proposal for that reason. Production failure patterns and on-call expectations would inform the budget.

**Cost of being wrong:** A crash between transactions can leave a failure uncounted. Counting infrastructure errors instead could exhaust healthy work during an outage. Operator recovery adds an explicit operational step.

## A16 — Bootstrap and probe semantics

**Ambiguity:** §2 says seed data “must be loaded at startup” and asks what each health endpoint reports, without specifying write ownership or probe dependencies.

**Decision:** Implemented. A dedicated bootstrap validates seed, runs migrations, and atomically upserts reference rows and the readiness marker. Seed values win per key and unrelated rows survive. Liveness measures whether the API answers. Readiness checks the database and bootstrap marker. Separate worker diagnostics are planned.

**Rationale:** One startup owner avoids duplicate migrations and keeps seed handling out of request processing. Worker health is a separate concern because reads can still succeed during a worker outage.

**Cost of being wrong:** If readiness is expected to guarantee moderation throughput, it can report success while a worker is unavailable. Full replacement of reference tables could erase unrelated rows.
