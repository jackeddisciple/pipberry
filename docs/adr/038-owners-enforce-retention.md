# ADR-038: Owners enforce retention, by their own wall clock

- Status: Accepted
- Date: 2026-12-23

## Context

A topic can limit how long and how much each partition keeps. Something has to turn that into
`trim` records, and age needs a clock although the protocol trusts none.

## Decision

- Retention is a policy and never a safety property. Every trim is a record in the chain, committed
  by the group's owner like any other, so a wrong clock can lose old records early but cannot break
  offsets, fencing or reads.
- The owner checks the groups it has open every `retention.check_interval` (5 minutes). It reads
  the topic's newest revision each time: trimming by a policy that was relaxed meanwhile could not
  be undone.
- By age, commits go while their `created_ms` is older than `retention_ms` on the owner's wall
  clock, oldest first, up to the first that is young enough. An idle log can become empty.
- By size, the oldest commits go until the encoded blocks fit `retention_bytes`. The newest commit
  always stays, however big it is.
- Only whole commits are trimmed, and all partitions of a group in one record.

## Consequences

- **Skew.** `created_ms` comes from the clock of the agent that committed and is compared with the
  clock of the agent that trims. A record is trimmed early or late by the difference between the
  two at most, plus one check interval late. With NTP that is well under a second. Keep retention
  far above any clock error you can have.
- A commit stamped in the future holds back everything after it until the clock catches up. That
  is late, never early.
- An agent whose clock jumps ahead by more than the retention empties the logs it owns. Watch clocks
  as you would watch disks.
- A check costs one GET per topic with open groups. A limit by age costs nothing more until something is
  old enough; then, and always for a limit by size, the reader catches up with the head first,
  one GET per commit it has not seen. It also does so for a partition it knows of nothing in, once
  its last look at the head is older than the limit: whatever landed since is younger than that.
- The simulator holds every trim against the policy and the operator's requests, and everything
  that stays against the policy (INV-02).

## Alternatives considered

- The newest timestamp in the log instead of a wall clock: immune to one bad reader, but a single
  commit from the future would expire the whole log, and an idle log would never expire.
- The store's `Last-Modified`: one clock for all, but it takes a request per segment and not every
  store agrees on what it means.
- Trims by the garbage collector: it has no write access, and only an owner may append.
