# ADR-005: One owner per commit group in v1

- Status: Accepted
- Date: 2026-12-11

## Context

Several writers could race for the same slot. With create-if-absent only one wins each slot, so
contention turns into retries, and the correctness argument gets harder.

## Decision

v1 allows exactly one owner per commit group at a time. Every non-epoch-change record is written
by the owner in effect, and no two agents commit at the same epoch (INV-13).

## Consequences

- A narrow, provable contract first.
- Group throughput is capped by commit latency; more groups and larger batches scale it.
- Multi-writer stays a later research mode, evaluated in simulation first.

## Alternatives considered

- Multiple concurrent writers per partition: every writer contends for the same slot and
  throughput collapses under contention.
