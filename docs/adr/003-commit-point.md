# ADR-003: The commit point is the create-if-absent of the next generation

- Status: Accepted
- Date: 2026-12-11

## Context

A log needs one atomic decision per append: which record occupies the next position. Object
stores offer a small set of atomic primitives, and providers differ in how well they implement
the newer ones.

## Decision

Each commit group has a chain `cg/<cg>/log/<gen>.json`. Generation `g + 1` is created with
`PUT If-None-Match: *`. The successful create is the linearization point of every batch it
references. Each record names its predecessor's SHA-256, so the chain is linear and verifiable.

## Consequences

- Only C1 (create-if-absent) and C2 (read-after-write) are required for safety.
- Every generation is kept, which gives a full audit trail and makes ambiguity decidable: an
  identical retry plus one read-back settles any outcome.
- At most one commit per group is in flight; throughput within a group comes from batching
  many producers into one commit.
- Chains grow without bound, so checkpoints and optional pruning are needed for recovery time.

## Alternatives considered

- A mutable manifest updated with If-Match: needs the newer primitive, loses history, rewrites
  a growing object, and inherits ETag differences across providers.
- An external metadata store (DynamoDB, etcd): exactly what this project tests removing.
- Committing through object tags or metadata updates: not conditional.
