# ADR-004: Fencing by epoch-change records; leases only for liveness

- Status: Proposed (accepted once takeover is implemented and simulated)
- Date: 2026-12-11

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

## Alternatives considered

- Lease objects with expiry: unsafe under pauses without a token check at the commit point.
- A lock service: an external coordinator, which the design avoids.
