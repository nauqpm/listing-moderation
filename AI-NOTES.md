# AI collaboration notes

I own the project plan, the context given to agents, and the prompts that define their work. I make the policy and architecture decisions, set the acceptance criteria, and review the evidence before treating a work package as complete.

## How the work was divided

The developer owned the product and architecture decisions, acceptance criteria, policy choices recorded in [ASSUMPTIONS.md](ASSUMPTIONS.md), and the final review of implementation and evidence. ChatGPT supported planning, requirement analysis, architecture discussions, trade-off evaluation, and prompt preparation. Antigravity performed the implementation and verification across persistence, HTTP endpoints, moderation rules, background processing, transaction handling, retry mechanisms, operator tooling, automated tests, and delivery checks.

The delegation rule was to give each tool a bounded task with explicit file scope, contract constraints, and verification commands. Shared schema and transaction boundaries were handled sequentially, with one writer per file.

## Examples of review findings

1. **PostgreSQL healthcheck race:** A healthcheck reported PostgreSQL healthy over a Unix socket before database creation finished. The healthchecks now use TCP and the observed database port.
2. **SQLAlchemy `JSONB` null binding:** `JSONB()` bound Python `None` as JSON `null` rather than SQL `NULL`, violating a lifecycle constraint. `none_as_null=True` corrected the distinction.
3. **Mixed-case duplicate headers:** A case-sensitive lookup missed duplicate idempotency headers in raw ASGI input. Header collection is now explicitly case-insensitive and covered by a unit test.
4. **Database error leakage and timeout bounds:** PostgreSQL `DETAIL` and `CONTEXT` text could echo sensitive values despite `hide_parameters=True`. Errors are sanitized before re-raising, with explicit connection, lock, statement, and idle-transaction bounds.
5. **R1 regex false positives:** A first regex accepted extended dotted and hyphenated tokens such as `f.a.k.e.r`. Boundary lookarounds and table-driven tests now reject those false positives.
6. **Recovery starvation:** Re-raising a post-claim publication error could skip pending moderation. The worker now records a guarded deferral and continues its fair cycle.
7. **Failure classification:** Only confirmed item-specific moderation-fact failures consume the item failure budget; systemic or programming failures use worker backoff without mutating item retry state.

## Revised approaches

- Failure recording uses a separate observation-guarded transaction after the business transaction rolls back. This keeps business writes fully rolled back and prevents a stale recorder from charging a newer generation.
- The domain implementation favors small, direct modules and existing domain models over redundant wrapper types.
- **Global Vietnamese accent stripping -> explicit seed aliases:** Abandoned broad accent stripping to avoid false positives on legitimate Vietnamese phrases (e.g., `"Mặt hàng giá rẻ"`, `"Hàng gia dụng"`), keeping explicit seed aliases (`hang gia` -> `hàng giả`, `hang nhai` -> `hàng nhái`).

## Verification evidence

- The implementation was verified incrementally with `make lint` and `make test` against PostgreSQL 17, plus isolated HTTP smoke tests using `PORT=18080 make run` and live failure/block/requeue checks.
- **Concurrency and reliability verification:** Audited all nine write paths (`+0/-0` production lines) against eight system-wide invariants (I1–I8: idempotent submission, automated decision immutability, human decision immutability, active duplicate protection, lifecycle consistency, retry consistency, stale-write protection, recovery and progress). Verified in WSL Ubuntu:
  - `git diff --check`: PASS
  - `make lint`: PASS (`All checks passed!`)
  - `make test`: PASS (`721 passed, 1 warning in 45.86s` — 512 unit/HTTP + 209 PostgreSQL 17 integration tests)
  - 3 consecutive runs of 70 concurrency & reliability tests: `70 passed` in `17.83s`, `19.27s`, and `20.91s`.

## Remaining limitations

- The guarantee is at most one committed result per moderation phase, not exactly-once evaluation or exactly-once external effects.
- Active duplicate protection holds across application write paths obeying the target-then-seller lock protocol; arbitrary external SQL writers are not protected.
- Post-rollback failure accounting is best effort across crashes (a crash between rollback and recording can lose a charge; overlapping identical observations can be coalesced).
- No unconditional liveness guarantee under sustained systemic outages or hot-seller contention.
- Restart durability is scoped to the active Compose session volume; `make run` teardown removes the volume.

