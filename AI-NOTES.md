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

- Repository inspection confirmed commit `a696681`, the FastAPI health routes, the PostgreSQL/Alembic bootstrap, tests covering atomic seed upsert, and 16 test function definitions. This was a source inspection. Parameterized cases can make the collected total higher.
- The earlier M1.1 report recorded 33 tests and a cold listener startup of approximately 83 seconds. The original run output was unavailable during this documentation review. Full cold HTTP readiness still needs its own evidence.
- The earlier report attributed a bootstrap race fix to switching the PostgreSQL health check to TCP. The checked-in Compose configuration confirms the explicit TCP probe. The original race logs were unavailable during this review.

## Reflection to complete before submission

I still need to add my own reflection on what the review changed, where delegation helped, and which parts of the workflow I would improve.
