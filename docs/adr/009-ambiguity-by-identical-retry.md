# ADR-009: Ambiguity is resolved by identical retry and read-back

- Status: Accepted
- Date: 2026-12-12

## Context

The commit point is a create-if-absent of `cg/<cg>/log/<gen>.json`. Object stores answer it
with a timeout, a reset, a 5xx or a 503 more often than anyone would like, and every one of
those can mean the create landed. Some providers also apply a write after the client gave up,
or answer 409 to a conditional create. A writer that treats any of these as a failure and
moves on can acknowledge a batch that is not committed, or commit one twice under different
offsets.

## Decision

- An ambiguous outcome is never a failure. The writer retries the **identical bytes** at the
  **same slot**, with jittered backoff from 20 ms to 2 s. It never re-numbers a batch, never
  rebuilds the record, and never commits it elsewhere.
- A 412 is settled by one read-back of the slot. Our exact bytes mean an earlier attempt
  landed. A higher epoch means a takeover fenced us. Anything else at our epoch, or a 404
  after a 412, is impossible under the protocol or a broken store, and halts the group with an
  alert that carries the records and a dump of the writer's state.
- A 409 on a log key is read back before any retry.
- A refused create (403, 400, missing bucket) answers `UNAVAILABLE` only if no attempt could
  have landed, and `UNKNOWN_RESULT` otherwise.
- After the commit deadline (60 s) the clients of a still ambiguous commit hear
  `UNKNOWN_RESULT` and the writer turns Uncertain: it stops serving and periodically recovers
  the chain past its head. An empty slot gets the same bytes again; a filled one is adopted.
  Retrying the same producer sequence then gets `DUPLICATE` with the original offsets.

## Consequences

- Every outcome is decidable with at most one GET, because only one record can ever be in
  the slot and we know its exact bytes.
- A delayed apply of an old attempt is harmless: it either lands first, and is our record, or
  its precondition fails when it lands.
- Clients see `UNKNOWN_RESULT` instead of a false failure, and idempotent producers make the
  retry safe, so no acknowledged batch is lost and none is duplicated.
- The writer must keep the bytes of the commit in flight until the slot is decided, even past
  the deadline, and the store must honour read-after-write for created keys (C2).
- Tests: one per row of the outcome table, driven by the memory store's fault hooks, plus
  random fault schedules checked against the reference model.

## Alternatives considered

- Fail the batch on a timeout and let the client retry: the client's retry would be a new
  record at a new slot, and the first might land too, so one batch commits twice.
- Rebuild the record on each retry, for example with a fresh attempt ID: a delayed apply of an
  older attempt would then look foreign, and the read-back could not tell ours from another
  writer's.
- Probe with a GET before every retry: costs a request per retry and still races a delayed
  apply. The create itself is the cheaper probe.
