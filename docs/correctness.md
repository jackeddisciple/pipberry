# Correctness contract

Version 1.0. This is what Pipberry guarantees, what it needs from object storage for that, the
failures it was built for, and what it deliberately leaves out. What checks each guarantee is
[at the end](#how-the-guarantees-are-checked).

Requirement keywords MUST, SHOULD and MAY follow RFC 2119.

## System model

| Element | Assumption |
|---|---|
| Agents | Crash-stop or crash-recovery. May pause for arbitrary periods and resume with stale memory. Not Byzantine. A restarted agent is a new incarnation: it fences the previous one with an epoch change before serving, so a request the old incarnation left in flight can only fail with 412. |
| Network | Messages may be delayed, dropped, duplicated or reordered. A store request may apply while its response is lost, or apply after the client gave up. |
| Clocks | Arbitrary skew, drift and jumps. Safety never depends on clocks; liveness assumes they eventually behave. |
| Object store | A set of linearizable per-key registers for the operations below; keeps acknowledged writes durably. |
| Credentials | Only Pipberry roles write under the Pipberry prefix. A principal with delete or overwrite rights can destroy data; the verifier detects but cannot prevent it. |

## Capabilities required from the store

| ID | Requirement | Used for | Required |
|---|---|---|---|
| C1 | Atomic create-if-absent: among concurrent creates of an absent key, at most one succeeds and the rest get 412 (or 409) | Commit point, takeover, fencing | Yes |
| C2 | Strong read-after-write: after a create succeeds, every later GET returns it | Ambiguity resolution, head probing, recovery | Yes |
| C3 | Authoritative keys are never overwritten or deleted except by GC and pruning | Chain immutability | Yes |
| C4 | Strong list-after-write | Fast cold-start head discovery | Optional (fallback: GET probes) |
| C5 | Conditional overwrite with If-Match | Hint object, heartbeats | Optional (fallback: best effort) |
| C6 | Checksummed uploads verified by the store | End-to-end integrity | Recommended |
| C7 | Ranged GET | Reading some blocks of a segment | Required for reads |

A provider that fails C1 or C2 in the provider lab is unsupported for authoritative mode,
whatever its documentation says. Pipberry refuses to start against such a profile unless
`--allow-unsafe` is given. It warns when it starts that way, and guarantees nothing from then on.

## Guarantees

Guarantees hold per partition (offsets and order) and per commit group (ownership and fencing).

| ID | Guarantee | Statement |
|---|---|---|
| G1 | Acknowledged durability | A record acknowledged as committed stays in the committed log at its offset until retention explicitly trims it. |
| G2 | Unique, contiguous offsets | Committed offsets form `0..n-1` with no reuse and no gaps; trims remove only a prefix. |
| G3 | Linearizable appends | If append A is acknowledged before append B is invoked, `offset(A) < offset(B)`. |
| G4 | Prefix reads | A fetch returns a contiguous, in-order slice of committed records starting at the requested offset, never uncommitted data. |
| G5 | Read freshness | In fresh mode a fetch issued after an ack observes it; in cached mode staleness is bounded by the head refresh interval (observed, not guaranteed). |
| G6 | Idempotent producers | Within the dedup window, a retried batch with the same producer ID and sequence is committed at most once and the retry returns the original offsets. |
| G7 | Stale-writer exclusion | After an epoch change to epoch `e` is committed, no record with epoch `< e` is committed at a later generation. |
| G8 | Recovery equivalence | Any agent that recovers a group reconstructs exactly the state implied by its committed chain. |
| G9 | Orphans stay invisible | Segments not referenced by a committed record are never served and are eventually collected. |

## Client-visible results

| Result | Meaning | Committed? | Client action |
|---|---|---|---|
| `OK` | A read, a lookup or an offset commit was served | | Done |
| `COMMITTED` | Commit object created, or our own earlier attempt found by read-back | Yes | Done |
| `DUPLICATE` | Same producer ID and sequence already committed within the window | Yes, once | Treat as success |
| `NOT_OWNER` | This agent does not own the group, or stepped down after losing its slot | Not by this attempt | Retry at the hinted owner, same ID and sequence |
| `UNKNOWN_RESULT` | Ambiguity not resolved before the deadline | Maybe | Retry with the same ID and sequence |
| `UNAVAILABLE` | Store unavailable, buffer full, or request budget exhausted (the reason starts with `BUDGET_EXHAUSTED`) | No | Back off and retry |
| `OUT_OF_ORDER_SEQUENCE`, `UNKNOWN_PRODUCER` | Producer session inconsistent or expired | No | Start a new producer |
| `INVALID_REQUEST`, `TOPIC_NOT_FOUND` | Request cannot be served | No | Fix the request |
| `OFFSET_OUT_OF_RANGE` | A fetch before the log start, or an offset commit past the end of the log | No | Go on at the log start in the answer, or commit an offset the log has |
| `OFFSET_CONFLICT` | Another member of the consumer group committed first | No | Read the offset, go on only if the partition is still yours |

## Not guaranteed

- Atomicity or ordering across partitions.
- Exactly-once delivery. Delivery is at-least-once; consumers deduplicate by
  `(topic, partition, offset)`.
- Availability while the store is unreachable or the request budget is exhausted. Pipberry fails
  closed and never acknowledges a write it has not committed.
- Meaningful record timestamps. They come from the owner's wall clock and are informational.
  Retention by age is as wrong as the clocks of the two owners involved are apart
  ([ADR-038](adr/038-owners-enforce-retention.md)).
- Protection against principals holding delete or overwrite rights on the prefix.

## Safety and liveness

G1 to G9 are safety properties: they hold in every execution the model allows. Liveness holds
only when the environment eventually behaves:

| Liveness property | Holds when |
|---|---|
| Writes to a group eventually succeed | The store is reachable, some agent is alive, budget remains, and membership settles long enough for one owner to commit |
| A crashed owner is eventually replaced | Survivors' heartbeats reach the store and the lease timeout elapses on their monotonic clocks |
| Ambiguous commits are eventually resolved | The store answers a GET of the attempted key |
| Orphan and trimmed segments are eventually [collected](protocols/retention.md) | GC runs and every intent slot of the segment is filled |
| Pending requests eventually complete | Faults stop for a quiet period |

Every fault at a store boundary, and what the client sees for it, has a test listed in the
[boundary fault matrix](evidence/boundary-matrix.md).

## How the guarantees are checked

The simulator checks each of these while a cluster runs through faults, and a bug planted
against each proves the check can fail ([checks](simulation.md#checks)).

| Guarantee | In the simulator | In the bucket |
|---|---|---|
| G1 | INV-01 every acknowledged record is in the log at its offset; INV-09 its bytes match | V-10, V-11, V-20 |
| G2 | INV-02 offsets are contiguous and never reused, nothing is trimmed that neither retention nor an operator asked for, and what retention lets go of goes | V-08, V-09 |
| G3, G5 | INV-03 each partition's history of appends and fresh reads is linearizable | |
| G4 | INV-04 reads return only what is committed; INV-05 in order, from where they asked | |
| G6 | INV-06 no sequence is committed twice | V-13 |
| G7 | INV-07 epochs never go back; INV-13 no two agents commit at one epoch | V-06, V-07 |
| G8 | INV-08 the chain links up; INV-11 recovery and INV-12 checkpoints equal replay | V-03, V-04, V-05, V-14 |
| G9 | INV-10 no segment is deleted while a record may still name it, and no record while it holds live data inline | V-12, V-17, V-20 |
| Liveness | INV-15 once faults stop, every group finds an owner unasked, takes a write, and every request is answered | |
| Consumer groups | INV-14 offset chains are contiguous and stay within the log, and members are told the truth about them | V-15 |
| C1, C2 | INV-16 nothing is acknowledged on a store that breaks them | |

What a run leaves in the bucket has to hold up as well. The [verifier](verifier.md) checks it from the
bytes alone and with code of its own. G3 to G5 are about what clients were told, which no bucket shows.
The scenarios, planted bugs and tests behind each line are in the
[traceability table](evidence/traceability.md).

## What exactly-once means here

- Produce: idempotent within the dedup window (G6). A property test checks it over 10,000
  random retry schedules: impatient and stale retries, faults at every put boundary, commits
  past their deadline and writer crashes with recovery from the bucket. Every sequence must end
  up in the chain exactly once, at the offsets every positive answer gave
  (`PIPBERRY_RETRY_SCHEDULES` changes the count).
- Delivery: at-least-once.
- Processing: effectively-once only when the consumer's side effect is idempotent by offset, or
  stores its offset in the same transaction as its output.
