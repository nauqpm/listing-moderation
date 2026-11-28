# Listing Moderation Service

Python 3.12, FastAPI, PostgreSQL 17 and two synchronous background worker slots.
Agent instructions are in AGENTS.md (GEMINI.md and CLAUDE.md point to it).
The HTTP contract is openapi.yaml; architecture and policy decisions are documented
in ARCHITECTURE.md and ASSUMPTIONS.md.

## Run and verify (WSL Ubuntu)

Requirements: Docker with Compose, make and curl. Python runs inside the image.
From the repository root:

```sh
make lint
make test
PORT=18080 make run
```

The default port is 8080. In another WSL terminal:

```sh
curl -fsS http://localhost:18080/livez
curl -fsS http://localhost:18080/readyz
```

Each make run creates its own Compose project and database volume. Keep that
foreground command running while operating on its data. SIGINT/SIGTERM tears down
only its session containers and volume. A worker restart preserves the database;
ending make run removes it. make test provisions and removes a separate database.
Do not run migrations, bootstrap, or schema-resetting integration tests against an
active session database.

## Inspect and requeue blocked work

Five confirmed item-specific failures block that processing phase. Delays after
failures one to four are 1, 2, 4 and 8 seconds. Seller contention does not charge
the budget. Infrastructure and programming failures use worker backoff instead.
Blocking preserves the business status and decisions. Blocked auto_approved and
published listings still prevent duplicates.

Find the project belonging to the API actually listening on the desired port.
The following commands run in a second WSL terminal from the same repository:

```sh
API_ID=$(docker ps --filter label=com.docker.compose.service=api --filter publish=18080 -q)
[ -n "$API_ID" ] && [ "$(printf '%s\n' "$API_ID" | wc -l)" -eq 1 ] || exit 1
PROJECT=$(docker inspect --format '{{ index .Config.Labels "com.docker.compose.project" }}' "$API_ID")
printf 'Active session: %s\n' "$PROJECT"
docker compose -p "$PROJECT" ps

# JSON lines, oldest blocked timestamp then UUID; default 20, maximum 100.
docker compose -p "$PROJECT" exec -T worker python -m listing_moderation.adapters.inbound.cli.operator inspect-blocked --limit 20

# Replace the UUID with an ID reported above, after fixing its failure cause.
docker compose -p "$PROJECT" exec -T worker python -m listing_moderation.adapters.inbound.cli.operator requeue --listing-id 00000000-0000-0000-0000-000000000000
```

Using exec inherits DATABASE_URL from the active worker container, including its
session network. It does not bootstrap, recreate the database, or delete a volume.
Do not invoke make run again to operate on an existing session: that creates a new
database. If the worker container is stopped, use the same project and image:

```sh
docker compose -p "$PROJECT" run --rm --no-deps worker python -m listing_moderation.adapters.inbound.cli.operator inspect-blocked --limit 20
```

Inspection includes id, status, failure_count, last_error_code, last_failed_at,
processing_blocked_at and retry_generation. Empty inspection produces no lines and
exits 0. Successful requeue prints listing_id and the incremented retry_generation.
Exit codes: 0 success; 2 invalid arguments, missing listing or ineligible/not-blocked
listing; 1 database/configuration/unexpected error. On a database error during
requeue, inspect persisted state before retrying: COMMIT acknowledgement may be lost.

Requeue locks the target and clears only retry metadata. It preserves all business
and idempotency state. Concurrent requests cannot both requeue the same blocked
generation. Pending rows resume moderation, auto_approved rows resume publication,
and published rows resume expiry only when the active worker TTL permits it.
Requeue never reopens completed decisions or bypasses duplicate checks.

## Optional expiry

LISTING_TTL_SECONDS is disabled when unset/empty. A positive whole number enables
expiry using the database clock and each listing's original published_at:

```sh
LISTING_TTL_SECONDS=3600 PORT=18080 make run
```

For an existing session, coordinate a worker restart with the new TTL (keep the
same PROJECT and database). Requeue itself does not enable TTL or force expiry:

```sh
LISTING_TTL_SECONDS=3600 docker compose -p "$PROJECT" up -d --no-deps worker
```

Retry metadata survives worker/process restarts within the session volume.
Post-rollback failure accounting is best effort across crashes: a crash between
rollback and recording can leave an attempt uncounted. There is no exactly-once
failure accounting or external-effect guarantee.
