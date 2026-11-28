# Listing Moderation — Agent Instructions

This is the canonical repository guide for Codex and Gemini. Start from the repository root. Codex uses this file directly. Gemini users start with `GEMINI.md` and follow its instruction to read this file. Apply the same workflow in either tool.

## Before editing

1. Inspect Git status and preserve work already in progress. Identify the authorized milestone, acceptance criteria, and affected code and tests.
2. Read `README.md` for commands, `openapi.yaml` for HTTP behavior, and the relevant sections of `ARCHITECTURE.md` and `ASSUMPTIONS.md` for design decisions. Consult `BRIEF.md` locally when available. Use `AI-NOTES.md` for reported history, and verify claims against current evidence.
3. For changes involving schema, HTTP behavior, transactions, or multiple roles, write a short plan naming the affected boundaries, invariants, and tests. Surface contract conflicts and ambiguous policy choices before implementing them.

## Stack and boundaries

- Use Python 3.12, FastAPI/Pydantic, synchronous SQLAlchemy Core with psycopg 3, PostgreSQL 17, and Alembic. Use pytest, Ruff, and Docker Compose through the checked-in Makefile. Check `pyproject.toml` before adding dependencies.
- Keep domain policy deterministic and independent of HTTP, SQL, and clocks. Pass in the required facts. Put transaction orchestration in application use cases and persistence, locking, and database time in PostgreSQL adapters. FastAPI routes handle transport and delegate use cases. Keep blocking database calls off the event loop.
- Keep bootstrap, API, and worker responsibilities separate. Use an Alembic revision for schema changes. Keep seed initialization atomic and preserve unrelated rows. API liveness, API readiness, and worker diagnostics have distinct meanings.
- Preserve the designed listing-as-work-item model. Apply status and generation guards to writes where specified. Follow the documented target-then-seller lock order and fresh ordinary duplicate lookup, mandatory R1/R3 gates, and the atomic human approval/publication transaction plus separate guarded automated publication and failure-recording transactions. Use PostgreSQL time for lifecycle decisions. R3 never uses candidate row locks or `SKIP LOCKED`; worker claiming may use `SKIP LOCKED`. Verify the documentation before changing any of these invariants.
- Validate untrusted data at the boundary. Bind SQL parameters. Keep tokens, raw request bodies, database connection details, and internal exceptions out of public errors and routine logs. Preserve the status codes, payloads, and validation order defined by the contract and project decisions.

## Implement and verify

1. For behavior changes, start with a focused failing test, implement the smallest complete change, then rerun the test and relevant regressions.
2. Use unit tests for pure policy and validation, HTTP tests for contract behavior, and real PostgreSQL integration tests for migrations, rollback, concurrent decisions, idempotency, retries, and row locks. Use independent transactions for concurrency tests. Test both the winner and the losing operation's final state.
3. Run `make test` for repository verification, `make lint` for Python changes, and `make run` with HTTP probes when launch or readiness is affected. Exercise the affected endpoints against the running service where appropriate. Report actual commands and results. Identify skipped checks and their blockers. Claim cold HTTP readiness only with a cold run and a successful HTTP probe.
4. Review the final diff for scope, contract changes, unsafe SQL, leaked data, and missing tests. Update the affected design or assumptions at milestone close and record the evidence for newly implemented behavior.

## Working across Codex and Gemini

Use either tool as the implementer and, when available, the other as an independent reviewer. Keep one writer per file at a time. Hand off the milestone, relevant decisions, files changed, verification output, and unresolved risks. For higher-risk changes, focus the review on FastAPI contract handling, PostgreSQL concurrency, or data exposure as appropriate. Use specialized reviewers if available and authorized. Review and verification remain the implementer's responsibility.

## Repository safeguards

- Preserve user edits and the original `seed/` and `openapi.yaml`. Read `BRIEF.md` locally only and never stage, commit, or share it. Keep project material private.
- Run integration checks in the isolated Compose environment. Confirm the database target before migrations, seed runs, or cleanup.
- Inspect Git diff and status before handing off. Obtain explicit approval for commits, tags, and pushes. Use a natural English commit message without milestone IDs or tags when asked to commit.


## Simplicity and Maintainability

- Implement the smallest correct solution that satisfies the brief and accepted assumptions.
- Prefer clear functions and existing domain models over speculative abstractions.
- Keep business logic readable enough to explain during a technical interview.
- Avoid duplicate validation, unnecessary wrappers, generic frameworks, and premature extensibility.
- Prefer cohesive modules and short functions. Investigate excessive complexity before adding more code.
- Do not optimize for line count or test count at the expense of correctness.
- Preserve concurrency, transaction, and data-integrity guarantees when simplifying code.
- Justify new abstractions with concrete requirements rather than hypothetical future needs.