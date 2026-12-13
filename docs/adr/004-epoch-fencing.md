# ADR-004: Fencing by epoch-change records; leases only for liveness

- Status: Accepted
- Date: 2026-12-11, accepted 2026-12-13

## Context

An owner can pause for minutes and resume believing it still owns its group. Time-based leases
are unsafe under pauses and clock skew unless a token is checked at the storage commit point.

## Decision

Ownership is recorded in the chain. A new owner fences the old one by creating the next slot
with an `epoch_change` record at epoch `e + 1`. A stale owner's next create targets an occupied
slot, fails with 412, and the read-back shows a higher epoch, so it steps down. Leases and
heartbeats only decide when to attempt a takeover.

## Consequences

- Safety is independent of clocks, pauses and lease expiry (G7).
- A wrong liveness decision costs an extra epoch and a short stall, never correctness.
- Every agent must step down on observing any higher epoch, through a 412, a probe or a read.
- An idle owner learns about a takeover only by probing `log/<head+1>`, which costs requests.
- A restart is a new incarnation: it fences the previous one with its own epoch change before
  serving, even when the agent ID is the same.
- The next record's prev hash seals in the bytes it links to, so a head the writer read rather
  than wrote is read again, and must match, before anything links to it.

## Evidence

`TestFencingHoldsUnderEveryFault` runs three agents that take over, hand off, pause, crash
and restart while clients produce, under each fault the memory store can inject (lost replies,
500s, 503s, 409s, 403s, false 404s and 412s, delayed applies, bit flips on read) and all of
them mixed. Every epoch's records come from its one owner, every `COMMITTED` is in the chain
once and was written by the agent that answered it, and no writer serves an epoch it does not
own. It found the head bit flip above, which the re-read now closes.

## Alternatives considered

- Lease objects with expiry: unsafe under pauses without a token check at the commit point.
- A lock service: an external coordinator, which the design avoids.
