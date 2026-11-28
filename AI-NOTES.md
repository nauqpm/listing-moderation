# AI collaboration notes

I own the project plan, the context given to agents, and the prompts that define their work. I make the policy and architecture decisions, set the acceptance criteria, and review the evidence before treating a milestone as complete.

## How I used AI so far

I used ChatGPT to refine plans, turn decisions into implementation prompts, and review the proposed work. Codex implemented the M1.1 foundation and helped prepare the architecture, assumptions, and agent instructions. I decided which policies and trade-offs to carry forward.

One example is my Q57 review of failure handling. I changed the proposed savepoint approach to a separate transaction after rollback, with guards that prevent a stale attempt from recording a failure against newer state. I also specified a clean volume for each run. The failure-handling change is a design decision for later implementation. The disposable Compose volume is present in the baseline.

## How I plan to delegate the next milestones

1. I write the milestone plan and prepare the context and prompt, including the relevant contract, design decisions, scope, and acceptance criteria.
2. I ask ChatGPT to break the plan into small tasks and identify dependencies. I review the breakdown and decide which tasks can run independently.
3. I assign each Gemini agent a bounded task with an explicit file scope, expected behavior, and a verification command. I sequence tasks that share a schema or transaction boundary and keep one writer per file.
4. I review the resulting diffs and test evidence before integrating them. I can use Codex for an independent review, especially where changes affect PostgreSQL concurrency or the HTTP contract. I use integration results to assess how the pieces work together.

This is the planned Gemini workflow. The work recorded at the M1.1 baseline was implemented with Codex.

## Verification record

- M1.1: the user's WSL logs contained `FATAL database moderation does not exist`, while PostgreSQL was declared healthy before `CREATE DATABASE` completed. Codex identified this as a likely temporary Unix-socket healthcheck race. Codex reported changing both Compose healthchecks to TCP using `-h 127.0.0.1 -p 5432`, and reported `33/33` tests passing in `1.49s` with exit code 0. These are historical reported results.
- M1.1: the user personally ran `make test` and `make run`, verified both health curls returned 200, and cleaned up with `Clean`. This is a historical user-run report, not a verification performed in this documentation task.
- M1.2: a PostgreSQL 17 integration test exposed SQLAlchemy's default `JSONB()` binding of Python `None` as JSON `null` (`Jsonb(None)`) rather than SQL `NULL`, which `ck_listings_automated_result_consistency` immediately rejected. Setting `JSONB(none_as_null=True)` on `submission_payload`, `automated_reasons`, and `human_reasons` in `src/listing_moderation/adapters/outbound/postgres/schema.py` fixed SQL `NULL` binding while keeping explicit JSON `'null'::jsonb` rejected by PostgreSQL CHECK constraints.
- M1.2 (A11 finalization): updated uncommitted Alembic revision `20260101_0002` and SQLAlchemy metadata to enforce the nine valid lifecycle states (atomic human approval and publication `needs_human -> published`, rejecting `auto_approved` with `automated_outcome='escalated'` and `human_outcome='approved'`). Verified in WSL Ubuntu via `make test` (`123 passed, 1 warning in 15.23s`, including `alembic.autogenerate.compare_metadata` returning zero drift), `make lint` (`All checks passed!`), and `PORT=18080 make run` (`200 {"status":"ok"}` on `/livez` and `/readyz`, `alembic_version = 20260101_0002`, zero leftover containers or volumes after `SIGTERM` teardown; warm Docker cache, not a cold-start measurement).
- M2.1 (HTTP parsing & validation): an ASGI duplicate-header test caught that Starlette's `request.headers.getlist("idempotency-key")` assumes ASGI header names are already lowercased, so a mixed-case duplicate `Idempotency-Key` header in raw ASGI `scope["headers"]` slipped through as `200` instead of `400 invalid_idempotency_key`. Replaced `request.headers.getlist(...)` in `src/listing_moderation/adapters/inbound/http/request_parsing.py` with `_get_header_values`, which inspects `request.scope["headers"]` case-insensitively without normalizing header values. Verified in WSL Ubuntu via `make lint` (`All checks passed!`) and `make test` (`327 passed, 1 warning in 17.66s`, covering the 123 baseline tests plus 204 new unit and HTTP contract tests).

## Reflection to complete before submission

I still need to add my own reflection on what the review changed, where delegation helped, and which parts of the workflow I would improve.
