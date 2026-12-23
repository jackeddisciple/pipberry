# ADR-010: Garbage collection by the slot-filled rule

- Status: Accepted
- Date: 2026-12-23

## Context

A crash between a segment upload and its commit leaves an orphan, and a trim leaves segments
nobody reads. Both cost storage. But a create that timed out may still land minutes later, so
"no record names it" and "it is old" do not prove that no record ever will.

## Decision

A segment is deleted only if all of this holds:

1. **Old**: made more than `gc.grace` (24 h) ago. This is defense in depth, not the argument.
2. **Not live**: every record that names it lies below its partition's log start, or none does.
3. **Slot-filled**: every slot `(cg, gen)` in its header holds some record. A commit may name a
   segment only at one of those slots and a filled slot can never be created again, so no
   commit can come to name it, however late a request lands.

- `internal/core/gc` is a pure machine. It takes heads and log starts from the chain, by way of
  verified checkpoints, never from a listing. LIST only proposes candidates.
- Whatever cannot be read, decoded or decided is kept for the next run.
- The head record is read twice. No later hash vouches for it, and one wrong bit in a log start
  would cost live data.
- Only the collector may delete. It gets credentials of its own, with GET, LIST and DELETE and
  no PUT; agents get no DELETE. Where a provider cannot separate the two, `store.Protect` does.
- **Collectors are not elected.** Any number may run at once. Each decision is conservative and
  each delete idempotent, so two runs only do the same work twice. Measured on MinIO, four at once
  sent 3.9 times the requests of one, deleted the same 8,000 segments and left a clean bucket
  ([B-16](../evidence/b16-gc.md)). At S3 list prices that is two cents more.

## Consequences

- An orphan whose slot is the next one of a group stays until the group commits again. In an idle
  group that is for as long as it is idle, at most a few segments each.
- A live segment costs its share of a listing and nothing else. One that goes costs a GET of its
  header, one per intent slot and a free DELETE.
- Several schedules may start a collection without coordination.
- The simulator runs overlapping collections that die partway next to delayed creates, and checks
  INV-10 as each delete lands. 50,000 seeds of SC-11 broke nothing.

## Alternatives considered

- Age alone: safe only if no request outlives the grace, which no store promises. This is planted
  bug BZ-07.
- Bucket lifecycle rules for segments: age alone again, and blind to retention by size.
- A lease for the collector: more protocol to get right, to save requests that cost next to nothing.
