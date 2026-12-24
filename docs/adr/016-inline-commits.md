# ADR-016: Inline commits for small flushes

- Status: Accepted
- Date: 2026-12-24

## Context

A flush costs two PUTs, one for the segment and one for the commit, and producers wait for one
after the other. A quiet group that flushes a few hundred bytes pays as much as one that flushes
4 MiB, and most of what it pays for is the round trips.

## Decision

- An append may hold its blocks itself, as base64 of the bytes a segment would hold. Then there is
  no segment. Such a record is commit format 2, and all of its blocks are inline. Every other
  record is still written as format 1, so nothing changes for a cluster that does not use this.
- One record holds at most 64 KiB of blocks. A takeover reads every record since the last
  checkpoint, up to 1,000 of them, so they have to stay small.
- A checkpoint names an inline block by its length and hash and leaves the bytes in the record
  (checkpoint format 3), so checkpoints do not grow with the data.
- `write.inline_threshold` sets how large a flush may be to go inline. The default is 0, which is
  never. An agent before 0.1.7 cannot read format 2, so every agent has to run 0.1.7 or later
  before it is set.
- No record announces the change of format. Each record says its own, and an agent that cannot read
  one gets no further in the chain, so it can neither serve the group nor take it over. A field in
  the epoch change would tell it earlier, but the agents that need telling do not know the field.
- While a commit is in flight, a batch that would go inline stays open. There is no segment to
  upload ahead of its turn, so it takes more records instead.
- In a cluster that [prunes](039-pruned-chains-keep-milestones.md) its chains, everything from the
  oldest record with live inline blocks on stays. Below it the pruner goes by the three checkpoints
  after that record, not the newest three. What a run reads then depends on what goes, not on how
  much stays.

## Consequences

- A small flush costs one PUT and one round trip, and a reader at the end of the log gets the data
  with the record it reads anyway.
- Base64 adds a third, and whoever reads the chain reads the data of every partition in the group.
  Both are why there is a limit.
- Garbage collection only knows segments. What retention trims of inline data goes when the chain
  is pruned, so a cluster without `gc.prune_chain` keeps it for good.
- A flush that loses its slot leaves nothing behind to collect.

## Alternatives considered

- A binary record, with the metadata in front and the blocks after it: no base64, but a second
  encoding for the one object whose bytes everything hangs on, and no longer readable as it is.
- Copying the data into the checkpoint's manifest: cold reads would need no records, and each
  checkpoint could be tens of megabytes.
- Small segments that several flushes share: the PUT for the segment stays, see
  [ADR-006](006-commit-groups.md) for sharing the one for the commit.
