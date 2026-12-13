# ADR-027: Zero required spend

- Status: Accepted 2026-12-13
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

## Consequences

- Evidence that needs paid infrastructure is named as missing, never faked.
- An idle agent's heartbeats alone exceed R2's free write allowance, so continuous runs never
  use R2.
- Free tiers change: limits live in dated profile files and are re-checked before cloud runs.
- The per-run guard (`store.Limit`) caps every `server start` on a real store. A refusal is
  handled like any other ambiguous outcome; it never turns an acknowledged write into a lost one.

## Alternatives considered

- A small monthly AWS budget: simpler evidence story, but excludes contributors and makes every
  bug in a loop cost money.
