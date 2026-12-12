# ADR-017: Idempotent producers with client UUIDv7 IDs and per batch sequences

- Status: Accepted
- Date: 2026-12-12

## Context

An ambiguous commit forces clients to retry without knowing whether the first attempt landed.
Without deduplication a retry appends the same records twice at new offsets. Kafka solves this
with broker-assigned producer IDs and per-record sequences, which needs a coordinator round
trip before the first write and state that lives outside the log. Pipberry has no coordinator:
the only durable state is the chain, and any agent may take over a group at any time.

## Decision

- A producer ID is 16 bytes chosen by the client. The SDKs generate UUIDv7 (48 bits of Unix
  milliseconds, then random), which is unique without coordination and sorts by creation. The
  server only requires a non-nil ID; the version is a client convention.
- Sequences count batches, not records. They are per `(producer, partition)`, start at 0 and
  never wrap: a key at the maximum sequence takes nothing new.
- Each commit record carries `(producer, seq)` on every block. The producer table is a pure
  function of the chain: rebuilt on recovery, applied only from resolved commit records, and
  never stored separately.
- Answers: the next sequence (or 0 for a key with no state) is accepted. A sequence among the
  last **5** committed batches is `DUPLICATE` with its original offsets; older ones are
  `DUPLICATE` with `out_of_window` and no offsets. A gap is `OUT_OF_ORDER_SEQUENCE`. A key with
  no state and a non-zero sequence is `UNKNOWN_PRODUCER`.
- A key is dropped after **7 days** of commit time without a write. Expiry is measured with
  commit timestamps and is part of the chain rules: the writer decides a request when it
  arrives and decides it again against the commit time of the record it is built into, so it
  never builds a record the chain would reject.
- A sequence still in flight is joined, not queued twice: the retry gets the same answer as the
  original.

## Consequences

- Retrying the identical `(producer, partition, seq)` after any outcome, including
  `UNKNOWN_RESULT` and a failover to another agent, commits the batch at most once and returns
  its offsets while it is in the window (INV-06).
- A producer idle for 7 days loses its state and restarts at 0. A retry older than that is
  refused instead of silently duplicated.
- The window and expiry must match on every writer, reader and verifier of a group, since they
  decide chain validity. They stay at the defaults until topic configuration records them.
- Tests: the table against a shadow ledger, window and expiry edges through the writer and the
  chain, a rapid property that predicts every answer from the reference model, and INV-06 over
  10,000 random retry schedules with faults, deadlines and crashes.

## Alternatives considered

- Server-assigned producer IDs: needs a coordinator or a chain record per producer before its
  first write, and an extra round trip for every new client.
- Per-record sequences: larger records and no benefit, since a batch commits or not as a unit.
- Keeping the table in a separate object: two sources of truth, and a crash between the commit
  and the table write would break deduplication on failover.
- Time-based expiry on the agent's clock: two agents could disagree about validity of the same
  record.
