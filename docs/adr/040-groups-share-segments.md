# ADR-040: The groups of an agent share segments

- Status: Accepted
- Date: 2026-12-24

## Context

A flush costs one commit for each group with records and one segment for each as well. The commits
have to stay, since every group has a chain of its own. The segments do not: a commit names a range
of bytes, and a segment header has room for 65,535 slots. An agent with 64 busy groups that flush
every 250 ms sends 512 PUTs a second and needs 260.

## Decision

- With `write.shared_segments` the writers of an agent hand their encoded blocks to one more
  machine, the packer. It waits 5 ms after the first batch, uploads one segment that lists the
  slot of every batch it got, and tells each writer where its blocks begin. 16 MiB go at once.
- Such writers flush on common ticks, `write.max_batch_delay` apart on the clock of the agent, and
  not that long after their first record. Otherwise they would hardly ever meet: with 64 groups,
  the 5 ms would catch one or two others.
- Nothing about a commit changes. It follows the upload, and the writer checks that the header it
  got back lists its slot. The packer settles an upload by the same rules, and the same code, as a
  writer that uploads by itself.
- The epoch in the header and the key is the newest among the writers. Nothing is decided by it.
- Flushes that go [inline](016-inline-commits.md) need no segment and are not affected.
- It is off by default. No format changes, so agents with and without it work together, older ones
  included.

## Consequences

- A flush costs a PUT per group and one more, instead of two per group. A group that is alone on
  its agent gains nothing.
- An append waits for half an interval on average and never longer than before, then up to 5 ms
  for the other groups. Their commits all go out at the same moment.
- A tick cuts a batch short. A group with one or two appends per interval commits up to 30% more
  often than with a timer of its own.
- An upload that fails takes the batches of all its groups with it, and clients retry them.
- Garbage collection takes a segment once every slot is filled and no group needs it. So a group
  with a long retention keeps the bytes of the others, and a slot that stays empty because its
  writer gave up holds the whole segment until somebody appends to that group again.

## Alternatives considered

- Sharing among the groups of one topic only. They have the same retention, so nobody would keep
  the bytes of others, but many small topics are what pays most for segments.
- One segment for all agents: they would have to talk to each other before every flush.
- Letting the store calls wait in the runtime and merging them there. A segment and its slots are
  protocol, and protocol runs in the simulator.
