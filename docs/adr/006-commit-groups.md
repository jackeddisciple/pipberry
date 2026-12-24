# ADR-006: Commit groups of cg_size partitions

- Status: Accepted
- Date: 2026-12-24

## Context

Every flush costs a commit PUT, and every chain costs its owner probes, hints, checkpoints and a
recovery. With a chain for each partition, 64 busy partitions that flush every 250 ms send 256
commits a second, about $3,300 a month on S3 before the first segment. Most of these records
name one small batch.

## Decision

- A commit group is `cg_size` partitions of a topic that share one chain, one owner and one epoch
  sequence. Partition `p` belongs to `<topic>.g<p div cg_size>`. The size is fixed when the topic
  is created and defaults to 1.
- One commit record holds what every partition of the group has in a flush. Offsets are still
  assigned per partition, from the head, and a partition's log is the part of the chain that names
  it. Trims, retention, dedup and consumer offsets stay per partition.
- A topic has whole groups only: `partitions` is a multiple of `cg_size` when it is created and
  after every change. The genesis record lists the partitions of its group for good, so a group
  that starts with fewer could never get the rest.

## Consequences

- Commits cost by the group and not by the partition: the same 64 partitions in groups of 16 send
  16 commits a second.
- Everything about ownership happens to a group. A takeover moves all of its partitions, and all
  of them wait for it.
- A group commits one record after the other. More partitions in it share that rate, and its
  batches grow until they reach `write.max_batch_bytes`.
- A reader of one partition also reads what the records say about the others, but only its own
  blocks.
- Grouping must not be visible to a client. A property test sends the same appends to groups of 1,
  4 and 16 and compares every offset, and the simulator runs every scenario at those sizes.

## Alternatives considered

- One chain per agent: the fewest commits, but moving one partition would split a chain.
- Changing the size of a topic later: offsets and producer state would have to move between chains
  in one step, and there is no such step on an object store. A new topic does the same.
