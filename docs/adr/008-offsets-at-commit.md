# ADR-008: Offsets are assigned at commit; segments hold relative order only

- Status: Accepted
- Date: 2026-12-11

## Context

A segment is uploaded before its commit. If it carried absolute offsets, a segment written for
a slot someone else filled would hold offsets that are now wrong, and an ambiguous commit could
not be retried at another position without rewriting data.

## Decision

Segments carry no absolute offsets. A block knows its records' relative order only. The commit
record that references a block assigns its offsets, starting at each partition's next offset as
recovered from the head. Each segment lists the exact slots `(cg, gen)` a commit may reference it
from.

## Consequences

- Offsets are unique and contiguous by construction: they come from one place, the head (G2).
- A segment uploaded for a lost slot is harmless garbage that can never be committed, and GC can
  prove it with the slot-filled rule.
- Readers must resolve offsets through commit records, never from segments, which is also what
  keeps uncommitted data invisible (G4, G9).

## Alternatives considered

- Offsets stamped into segments at upload: breaks on every lost race and every ambiguous commit.
- Segments without intents: orphan collection would depend on clocks and timeouts.
