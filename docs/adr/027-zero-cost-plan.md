# ADR-027: Zero required spend

- Status: Accepted 2026-12-13, the guard added 2026-12-24
- Date: 2026-12-11

## Context

Pipberry is built by one person. Every claim must be reproducible by anyone, and nothing should
depend on paid infrastructure to be built, tested or demonstrated.

## Decision

- Development and CI run on a laptop and standard GitHub-hosted runners only.
- MinIO in Docker is the default store for integration tests and anything that runs
  continuously.
- Real-provider evidence uses the Cloudflare R2 free tier inside a request budget; AWS S3 is an
  optional column that needs an explicit spend flag set by a human.
- Every command that can touch a cloud provider prints its projected requests first and refuses
  to exceed the configured budget, which defaults to $0.

### The guard

- A run on a store that is not local gets its caps before it starts, the least of
  `budget.per_run_*`, what is left of `budget.per_month`, and what `budget.max_spend_usd` pays for
  once the free tier is used up. If the projection does not fit, nothing is sent.
- `server start` projects an hour of an idle agent, `storage check` and `provider test` all they
  send. What `verify`, `gc run` and `debug` send depends on what is in the bucket, so they
  are only capped.
- Requests are counted where they leave the process, so the SDK's retries count too. The
  ledger of the month is written before they are sent: a crash makes it say too much, never
  too little.
- Before the budget is gone an agent stops accepting appends. What is left then, 12 class A and 4
  class B requests for each group with appends in hand, settles those. Clients are told
  `UNAVAILABLE` with a reason that starts with `BUDGET_EXHAUSTED`.
- Past that the reserve allows only reads that decide a commit already sent. A refused request
  was never sent, so refusing it cannot hide a write.

The guard is in the driver and the server. The core knows only that a request can be refused.

## Consequences

- Evidence that needs paid infrastructure is named as missing, never faked.
- An idle agent's heartbeats alone exceed R2's free write allowance, so continuous runs never
  use R2.
- Free tiers change: limits live in dated profile files and are re-checked before cloud runs.
- A store without a free tier needs `budget.max_spend_usd` above 0 besides `--allow-spend`.
- An agent that reaches its cap has to be restarted with a higher one. Its groups move to the
  others once its heartbeats stop.
- The month is counted per machine. What others sent has to be entered with `pipberry budget set`.

## Alternatives considered

- A small monthly AWS budget: simpler evidence story, but excludes contributors and makes every
  bug in a loop cost money.
- Asking the provider what was used: needs other credentials, and lags by hours.
- A reserve only for reads: a write that failed before it landed cannot be read back, and in the
  simulator such appends were left undecided once the budget was gone.
