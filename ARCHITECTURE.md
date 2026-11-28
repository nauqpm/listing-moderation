# Listing Moderation Service

## Purpose and system shape

The service accepts a classified listing, records it as `pending`, and returns immediately. Background workers evaluate deterministic moderation rules and move the listing through a durable lifecycle. PostgreSQL stores both the public listing and the work state, so a single database transaction can arbitrate idempotency, claims, seller locks, decisions, retries, and publication.

The runtime has four responsibilities:

| Role | Responsibility |
| --- | --- |
| Bootstrap | Validate seed files, run Alembic migrations, atomically upsert reference data, and write the readiness marker. |
| API | Expose health, submission, reads, and human decisions through FastAPI. Blocking database work runs in a threadpool. |
| Worker | Moderate pending listings, recover automated approvals awaiting publication, expire eligible listings, and expose an internal operator CLI. |
| PostgreSQL 17 | Persist reference data and listing state and arbitrate concurrent writes under `READ COMMITTED`. |

The implemented lifecycle is:

```text
draft -> pending -> auto_rejected
                 -> auto_approved -> published -> expired
                 -> needs_human -> published
                                -> rejected
```

`draft` is shown for context only; this service starts at `pending`. Automated and human moderation are separate phases. A phase has at most one committed result; rule evaluation and external effects are not promised exactly once.

## Moderation policy

The domain layer is deterministic and independent of HTTP, SQL, and clocks. It receives explicit listing, seller, category, and duplicate facts and returns structured reasons.

- R1 rejects banned keywords in title or description using normalized, bounded matching and explicit seed aliases.
- R3 rejects an active duplicate for the same seller, category, exact price, and normalized title/description.
- R4 bypasses R2 and R5 for sellers with `trust_score >= 80`, but R1 and R3 still apply.
- R2 escalates prices strictly above 3x or strictly below one-third of the category median.
- R5 escalates listings from unverified sellers.

R1 runs before seller locking. If it clears, the worker locks the seller, performs a fresh ordinary duplicate lookup, and evaluates R3, R4, then R2/R5. R3 never uses candidate row locks or `SKIP LOCKED`; worker claiming may use `SKIP LOCKED`.

## HTTP and data boundaries

`POST /v1/listings` validates bounded streaming input, strict UTF-8 JSON, unique keys, depth 64, integer prices, headers, and references before atomically inserting `pending`. An optional case-sensitive `Idempotency-Key` is globally unique. Equal JSONB payloads replay the current listing; a changed payload returns `409`. Ambiguous keyed commits return `503` and converge safely on retry. Unkeyed ambiguous commits can create a duplicate.

`GET /v1/listings` and `GET /v1/listings/{id}` are read-only, parameterized queries. Collection results are newest-first by `created_at DESC, id DESC`; filters use exact `AND` semantics and limits are 1–100, default 20. Public projections exclude idempotency keys, raw submission payloads, normalized text, lifecycle timestamps, and retry metadata. The current decision comes from the human phase when present, otherwise the automated phase.

`POST /v1/listings/{id}/decision` locks the target first, accepts only an eligible `needs_human` listing, then for approval locks the seller and performs a fresh R3 lookup. Approval commits `needs_human -> published`, the structured `HUMAN` reason, and `published_at` atomically. Rejection commits `needs_human -> rejected` without a seller lock. Concurrent losers observe the committed winner and return `409`; bounded database contention or ambiguous commits return sanitized `503` responses.

All public errors use static envelopes. Request bodies, tokens, SQL parameters, internal exceptions, PostgreSQL diagnostics, and moderator notes are not written to routine logs or public errors.

## Transactions, locks, and publication

Automated moderation claims one pending row with `FOR UPDATE SKIP LOCKED`. R1 rejection can commit without seller locking. Otherwise the transaction acquires the seller `FOR NO KEY UPDATE NOWAIT`, runs a fresh duplicate query, and guardedly writes the automated result. The target-then-seller order serializes listings for one seller while allowing different sellers to proceed.

Automated approval first commits `pending -> auto_approved`. A separate guarded transaction changes only eligible `auto_approved` rows to `published`, locks no seller, reruns no rules, and uses PostgreSQL time. The worker processes oldest recovery candidates before pending work so a crash between transactions does not permanently strand an approval.

Human approval and publication are one guarded transaction. PostgreSQL checks enforce consistent lifecycle/result combinations, including the separation between automated and human outcomes. Existing committed results cannot be overwritten by stale attempts.

## Worker scheduling, retries, and operator recovery

Two worker slots run a fair cycle: one oldest-first publication recovery pass, one oldest-first pending moderation pass, and one oldest-first expiry pass when TTL is enabled. Idle polling is 200 ms. Seller lock contention rolls back and defers 100–300 ms without consuming the failure budget. Infrastructure or programming errors use capped 1–30 second worker backoff.

Confirmed item-specific fact failures use a persistent five-failure budget with delays of 1, 2, 4, and 8 seconds. The fifth failure blocks that processing phase without changing business status or duplicate protection. Failure recording occurs in a separate guarded transaction after rollback; a crash between rollback and recording can lose a charge. The internal CLI lists blocked rows and requeues one guarded generation without reopening a decision.

## Expiry, storage, and probes

`LISTING_TTL_SECONDS` is disabled by default. When set to a positive value from 1 to 315,360,000, the worker moves eligible `published` rows to `expired` using PostgreSQL time, target-then-seller locking, and guarded rechecks. A published row remains an active R3 duplicate until expiry commits. `published_at` uses transaction time, so it can precede commit wall-clock time when a transaction is long-running.

Each `make run` session uses one PostgreSQL volume and a unique Compose project. Worker and API restarts preserve committed rows while the session volume remains. Normal shutdown removes only that session's resources and volume; a fresh run starts empty.

`/livez` reports that the API can answer. `/readyz` checks PostgreSQL and the bootstrap marker. Worker availability is intentionally separate and is observed through worker logs and the operator CLI.

## Verification and known limits

Recorded verification evidence includes `git diff --check`, `make lint` with all checks passing, `make test` with 721 passing tests and one warning, and three consecutive runs of 70 concurrency/reliability tests passing in 17.83s, 19.27s, and 20.91s. Isolated HTTP smoke tests used `PORT=18080 make run`.

The guarantees are conditional: active duplicate protection covers application paths that obey the locking protocol, not arbitrary external SQL; failure accounting is best effort across crashes; sustained outages or hot-seller contention can prevent progress; and restart durability ends when the session volume is removed. Production work would first add durable retention/backups, authentication and authorization, metrics/alerts, and a tested scale-out strategy.

See [ASSUMPTIONS.md](ASSUMPTIONS.md) for the required A1–A16 decisions, [README.md](README.md) for operation commands, and [AI-NOTES.md](AI-NOTES.md) for the collaboration record and review findings.
