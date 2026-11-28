# Listing Moderation Service

Asynchronous classified-listing moderation service implementing the HTTP contract in [openapi.yaml](openapi.yaml). Submissions commit as `pending` and return `202 Accepted` immediately; background worker slots evaluate rules R1–R5, publish approved listings, and optionally expire published listings while human moderators resolve `needs_human` items.

**Stack:** Python 3.12, FastAPI, Pydantic, synchronous SQLAlchemy Core (psycopg 3), Alembic, PostgreSQL 17, and two synchronous background worker slots.

**Documentation:**
- [AGENTS.md](AGENTS.md) — canonical agent instructions ([GEMINI.md](GEMINI.md) and [CLAUDE.md](CLAUDE.md) point to it)
- [openapi.yaml](openapi.yaml) — normative HTTP API contract
- [ARCHITECTURE.md](ARCHITECTURE.md) — system boundaries, transaction/locking design, and production trade-offs
- [ASSUMPTIONS.md](ASSUMPTIONS.md) — requirement ambiguities, decisions, rationales, and trade-offs
- [AI-NOTES.md](AI-NOTES.md) — AI collaboration record, catches, and verification evidence

## Prerequisites

Only **Docker (with Compose)**, **`make`**, and **`curl`** are required on the host. No local Python virtual environment, manual migration, manual seed step, or extra environment variables are needed — Python and all dependencies run inside the Docker image, and `make run` handles database startup, migrations, and seed bootstrap automatically.

## Quick start, test, and lint

From the repository root:

```sh
# Start PostgreSQL 17, run migrations + seed bootstrap, and start API + worker (foreground)
make run

# Or override the host port (default: 8080)
PORT=18080 make run
```

In a second terminal:

```sh
# Health probes
curl -fsS http://localhost:8080/livez
curl -fsS http://localhost:8080/readyz

# Run full unit, HTTP, and PostgreSQL 17 integration test suite (isolated test DB)
make test

# Run Ruff linter inside the test image
make lint
```

## HTTP examples

Seed data in `seed/` includes trusted seller `s-1001` (`trust_score: 92`, verified), ordinary seller `s-1002` (`trust_score: 64`, verified), unverified seller `s-1004` (`trust_score: 70`, `verified: false`), and categories such as `c-phones` (median `6000000` VND) and `c-laptops` (median `18000000` VND).

```sh
# 1. Submit a listing (idempotent via Idempotency-Key)
curl -fsS -X POST http://localhost:8080/v1/listings \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: demo-key-1" \
  -d '{
    "seller_id": "s-1002",
    "category_id": "c-phones",
    "title": "Used smartphone in good condition",
    "description": "Battery 90%, includes charger",
    "price_vnd": 6000000
  }'

# 2. Fetch listing status and explainable decision (replace <LISTING_ID>)
curl -fsS http://localhost:8080/v1/listings/<LISTING_ID>

# 3. List listings with optional filters (seller_id, status, limit 1..100)
curl -fsS "http://localhost:8080/v1/listings?seller_id=s-1002&status=published&limit=20"

# 4. Submit a listing that escalates to needs_human (unverified seller s-1004)
curl -fsS -X POST http://localhost:8080/v1/listings \
  -H "Content-Type: application/json" \
  -d '{
    "seller_id": "s-1004",
    "category_id": "c-phones",
    "title": "Smartphone from unverified seller",
    "description": "Clean screen",
    "price_vnd": 6000000
  }'

# 5. Resolve a needs_human listing (approve -> published, reject -> rejected)
curl -fsS -X POST http://localhost:8080/v1/listings/<ESCALATED_ID>/decision \
  -H "Content-Type: application/json" \
  -d '{
    "decision": "approve",
    "moderator_id": "mod-1",
    "note": "Verified photos and price"
  }'
```

## Configuration and optional expiry

No environment variables are required for default operation.

| Variable | Default | Description |
| --- | --- | --- |
| `PORT` | `8080` | Host port mapped to the API container (`PORT=18080 make run`). |
| `LISTING_TTL_SECONDS` | *(unset / disabled)* | Positive integer (`1..315360000`) enabling dynamic expiry of `published` listings using PostgreSQL time and each listing's original `published_at`. |

```sh
# Run with 1-hour expiry enabled
LISTING_TTL_SECONDS=3600 PORT=18080 make run
```

To change `LISTING_TTL_SECONDS` on an active session without recreating its database, restart only the worker in that Compose project:

```sh
LISTING_TTL_SECONDS=3600 docker compose -p "$PROJECT" up -d --no-deps worker
```

## Storage lifecycle, worker recovery, and shutdown

- **Session isolation:** Each `make run` creates a unique Compose project (`lm-run-<timestamp>-<pid>`) and dedicated PostgreSQL volume. Keep `make run` running in the foreground while using that session.
- **Shutdown and cleanup:** Press `Ctrl+C` (`SIGINT`) or send `SIGTERM` to `make run`. The worker drains in-flight work (up to 15 s application timeout / 20 s Docker stop grace period), and the Makefile removes only that session's containers, network, and volume (`docker compose -p "$PROJECT" down -v --remove-orphans`). Unrelated Docker resources are untouched.
- **Worker restart durability:** Restarting the `worker` container within an active session preserves all committed listings, decisions, and retry metadata in the session's PostgreSQL volume, and automatically recovers any `auto_approved` rows awaiting publication. Ending `make run` deletes the session volume.
- **Test isolation:** `make test` provisions and tears down its own separate Compose project (`lm-test-*`) backed by a tmpfs PostgreSQL database; it does not touch any active `make run` session.

## Operator commands (inspect and requeue blocked work)

Five confirmed item-specific failures (`ModerationFactError`) block that processing phase (delays after failures 1–4 are 1, 2, 4, and 8 seconds). Seller lock contention does not consume the failure budget, and infrastructure/programming errors use worker backoff instead. Blocking preserves business status, decisions, and R3 duplicate protection.

In a second terminal, identify the active Compose project for your running port (default `8080` or your `PORT` override) and run the internal operator CLI inside the `worker` container:

```sh
PORT_IN_USE=8080
API_ID=$(docker ps --filter label=com.docker.compose.service=api --filter publish="$PORT_IN_USE" -q)
[ -n "$API_ID" ] && [ "$(printf '%s\n' "$API_ID" | wc -l)" -eq 1 ] || exit 1
PROJECT=$(docker inspect --format '{{ index .Config.Labels "com.docker.compose.project" }}' "$API_ID")
printf 'Active session: %s\n' "$PROJECT"

# Inspect blocked listings as JSON lines (oldest blocked_at, then UUID; default 20, max 100)
docker compose -p "$PROJECT" exec -T worker python -m listing_moderation.adapters.inbound.cli.operator inspect-blocked --limit 20

# Requeue a blocked listing after fixing its underlying cause (replace UUID)
docker compose -p "$PROJECT" exec -T worker python -m listing_moderation.adapters.inbound.cli.operator requeue --listing-id 00000000-0000-0000-0000-000000000000
```

If the `worker` container is stopped in that session, use `run --rm --no-deps` against the same `$PROJECT`:

```sh
docker compose -p "$PROJECT" run --rm --no-deps worker python -m listing_moderation.adapters.inbound.cli.operator inspect-blocked --limit 20
```

Exit codes: `0` success (empty `inspect-blocked` prints no lines); `2` invalid arguments, missing listing, or ineligible/not-blocked listing; `1` database, configuration, or unexpected error. Requeue clears only retry metadata, increments `retry_generation`, and never reopens completed decisions or bypasses R3 duplicate checks.
