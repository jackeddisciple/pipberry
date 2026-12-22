# ADR-036: Consumer offsets are chains, and commits name what they build on

- Status: Accepted
- Date: 2026-12-22

## Context

Consumer groups need a durable position per partition that survives any agent, and two members
that work on one partition by mistake must find out. There is no broker to keep the position and
no group protocol in this version: members name their partitions themselves.

## Decision

- A group's offset in a partition is its own hash-linked chain,
  `groups/<group>/<topic>/<partition>/log/<gen>.json`. A commit creates the next generation with
  `If-None-Match: *`. The newest generation is the offset, whatever it is: a group may go back.
- Any agent writes any offset chain. There is no owner and no epoch, because the
  create-if-absent alone orders the commits.
- A member commits on top of the generation it last saw. If that is no longer the newest, the
  answer is `OFFSET_CONFLICT` with the newest commit, and nothing is written: somebody else works
  on this partition. The member reads the offset again and commits only if it still wants to.
- A commit without a generation goes on top of whatever is newest. That is for operators and
  for groups with one member.
- A repeated commit is recognized by its content: if the generation it wanted holds the same
  member, offset and metadata, it already landed. So a member can retry through any agent.
- A create whose answer is lost is sent again with identical bytes or read back until it is
  decided, and answered `UNKNOWN_RESULT` if it is not in time.
- The newest generation is found with GETs only, in steps of 1, 2, 4, 8 and so on until one is
  missing, then by halving the last step. Agents remember it, and every read probes the slot
  after it, so an offset read always reflects all commits answered before it.
- An offset beyond the partition's end is refused, so a chain never points past the log.

## Consequences

- A commit costs one PUT. A read costs one GET on an agent that knows the chain, and about
  `2 log2(n)` on one that does not. No LIST is used, and none is needed for correctness.
- Chains only grow: one small object per commit. Members should commit every few seconds, not per
  record. Nothing prunes them yet, and whatever does must leave the search a place to start.
- Conflicts report a shared partition but do not prevent double processing. Consumers stay
  idempotent by offset, as [the consumer rules](../sdk.md) already ask.

## Alternatives considered

- One object per group, overwritten with `If-Match`: a lost answer cannot be told from a lost
  race by content alone, and there is no history to audit.
- Offsets inside the partition's commit chain: every consumer commit would go through the
  partition's owner and compete with producers.
- Offsets in an internal topic, as Kafka does: needs compaction and an owner per group.
