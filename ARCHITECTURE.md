# Listing Moderation Service

A submission commits a pending listing and returns immediately. PostgreSQL holds both the public listing state and the state workers need to resume processing. The two decisions that shape the system are to use the listing itself as the work item and to serialize approval by seller.

## Runtime and ownership

| Role | Responsibility | Status |
| --- | --- | --- |
| Bootstrap | Validate the seed, run Alembic, then atomically upsert reference data and write the readiness marker | Implemented |
| API | FastAPI transport for health, submission, reads, and human decisions | Health implemented. Listing endpoints designed. |
| Worker | Evaluate pending listings, publish approvals, and expire eligible listings | Designed |
| PostgreSQL 17 | Persist reference data and listing state and arbitrate concurrent writes | Reference schema implemented. Listing schema designed. |

The service runs on Python 3.12 with synchronous SQLAlchemy Core and psycopg 3. Inbound HTTP and worker adapters call application use cases. Application code owns listing transaction boundaries. PostgreSQL adapters execute queries and acquire locks. Policy functions take explicit inputs and return deterministic results. Duplicate arbitration supplies a database-backed fact to the decision.

## From request to visible outcome

| Operation | State and result |
| --- | --- |
| Submit | Commit a new `pending` listing and return 202. An exact replay returns 200 with the current status. |
| Automated moderation | A guarded write moves `pending` to `auto_rejected`, `needs_human`, or `auto_approved`. |
| Human decision | Resolve only `needs_human`. Rejection yields `rejected`. Approval must pass duplicate arbitration before it can enter publication. Concurrent or repeated decisions return 409. |
| Publish | Attempt publication immediately after approval in a separate transaction. The worker recovers committed approvals awaiting publication. |
| Expire | With TTL enabled, advance eligible `published` listings to `expired` using database time. |

The API supports submission, lookup by ID, filtered listing, and human decisions under `/v1/listings`. The automated and human results are retained separately on the listing. The public human result includes moderator ID and note. Structured reasons carry the applicable `DEFAULT` or `HUMAN` marker. Drafts and authentication are outside scope.

### Request and replay contract

Validate the schema first, resolve idempotency second, and validate seller/category references before inserting a new listing. The optional `Idempotency-Key` is globally unique, nullable, case sensitive, and reserved only by a committed listing. Its lifetime follows that listing. Store the full JSONB request only when the key is present. Compare full JSON values, including unknown fields. A changed payload under the same key returns 409.

Accept UTF-8 JSON within 1 MiB and depth 64. Reject duplicate object keys, NUL, unpaired surrogates, and nonfinite numbers. Integer fields require lexical JSON integers within int64. The header key is ASCII, limited to 128 characters, and excludes whitespace and commas. Use the contract's response shapes and a uniform error envelope. Validate list filters and limits. Sort newest first with ID as the tie-breaker.

## Approval and duplicate arbitration

1. Evaluate R1 and report all distinct original matched terms. A hit rejects immediately. Match literal terms at case-insensitive word boundaries with NFKC, casefolding, and whitespace normalization. Explicit Vietnamese aliases and limited hyphen/dotted variants cover known cases. Global accent stripping and fuzzy matching are outside the policy.
2. If R1 clears, run R3. Compare exact seller, category, and price, plus title and description normalized with NFC, lowercase, NFC again, and collapsed whitespace. Search active `auto_approved` and `published` rows.
3. If R3 clears, R4 trust >= 80 approves directly. Otherwise evaluate both R2 and R5 for escalation, using exact integer inequalities for R2.

An approval transaction locks the target listing first, then the seller row with `FOR NO KEY UPDATE` under READ COMMITTED. The duplicate query runs after the seller lock and uses a fresh snapshot without `SKIP LOCKED`. The first committed approval wins. A human approval that finds a duplicate returns 409 and leaves the listing unchanged. Publication preserves active membership. Expiry can remove it.

The proposed 26-column listing model embeds the data needed for these transitions. It excludes separate jobs and history tables, a persisted duplicate fingerprint, and a fixed `expires_at`.

## Worker behavior under load and failure

Run two workers by default. Each cycle takes at most one item from each pass in order: publish recovery, pending moderation, expiry. Workers claim target rows with `SKIP LOCKED`. Seller locks use `FOR NO KEY UPDATE NOWAIT`, with 100–300 ms deferral on contention. Human decisions use bounded blocking. Expiry uses the same worker locking protocol.

State changes are atomic and conditional. Roll back an unsuccessful evaluation before recording an eligible failure in a separate transaction. Guard the failure write by expected status and proposed `retry_generation`, and increment the counter atomically. Cap eligible failures at five per listing. Lock contention, deadlocks, and database errors leave that budget untouched. Provide internal inspection and guarded requeue for exhausted work.

Poll every 200 ms. Retry backoff starts at 1 s and caps at 30 s, with a 30 s global backoff. Proposed bounds are 2 s for locks, 5 s for statements, 15 s for idle transactions, and 15 s for shutdown. Dynamic TTL defaults to disabled. Coordinate a restart across workers when changing it.

## Launch, readiness, and review

Each `make run` has its own Compose project and volume. Data survives within the session and normal shutdown removes the volume. `make test` provisions separate dependencies. Bootstrap runs before the API. Seed values are authoritative per key, upserted together with the readiness marker, and unrelated rows survive. Run bootstrap as a dedicated startup task.

`/livez` reports that the API can answer. `/readyz` checks PostgreSQL and the bootstrap marker. Worker diagnostics are independent of API readiness. The verified baseline `a696681` includes the bootstrap role, reference tables, and health probes. The approximately 83-second listener timing is reported history. Full cold HTTP startup still needs verification.

Keep this as the system design across milestones. Update the affected sections with code and test evidence as they ship. See [assumptions](ASSUMPTIONS.md), [the API contract](openapi.yaml), and [the submission notes](AI-NOTES.md).
