# Consumer offsets

Version 1.0. Where a consumer group is in a partition is a chain of its own,
`groups/<group>/<topic>/<partition>/log/<gen>.json`. The record is described in
[formats](../formats.md#consumer-offsets), the reasons in
[ADR-036](../adr/036-consumer-offsets-are-chains.md). The machine is `internal/core/offsets`.

Any agent serves any chain. Nothing is owned, no epoch is involved, and a group of consumers
costs its partition's owner nothing.

## Committing

A commit names the offset, the member, and `on`, the generation the member saw last (0 for an
empty chain).

1. The agent makes sure the log reaches the offset ([`Reach`](read.md#where-the-log-ends)).
   `OFFSET_OUT_OF_RANGE` otherwise.
2. It creates generation `on + 1`, linked to `on` by hash, with `If-None-Match: *`.
3. `200`, or a read back that shows our bytes: `OK`.
4. `412` with someone else's bytes: the commit did not land and never will. It finds the newest
   generation and answers `OFFSET_CONFLICT` with it, or `OK` if the slot holds the same member,
   offset and metadata, which is this commit on an earlier try.
5. A timeout, `409`, `429` or `5xx` decides nothing: the identical bytes go again, up to a
   deadline of 30 s, then `UNKNOWN_RESULT`. Sending the commit again, to any agent, settles it.

Without `on` the commit goes after whatever is newest, and after losing a slot it tries the next
one. A commit that would repeat the newest record writes nothing.

## Reading

The offset is the newest generation. Generations are created one after another and each links
to the one before, so there are no holes: a generation whose next slot is empty is the newest.
From the newest it knows an agent steps 1, 2, 4, 8 ahead until a slot is empty, then halves the
last step. An agent that is up to date needs one GET, an agent that knows nothing about
`2 log2(n)`. A read is answered only once a slot was seen empty after it arrived, so it reflects
every commit answered before.

## Members

There is no group protocol: consumers name their partitions. Two members on one partition see it
at the next commit, because one of them builds on a generation that is no longer the newest.
That member should read the offset and go on only if the partition is still its own.

## Limits

| Setting | Default |
|---|---|
| Deadline per request | 30 s |
| Chains remembered per agent | 4,096, least recently used first out |
| Requests waiting per chain | 256 |

Requests for one chain are served in order, and those waiting to read share one look. Chains do
not wait for each other. A record that cannot be there raises `corrupt_chain` and its chain
answers `UNAVAILABLE`.
