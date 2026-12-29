# ADR-047: In the playground a day is a cluster, and the store throws it away

- Status: Accepted
- Date: 2026-12-29

## Context

The [playground](../playground.md) is for strangers, and nothing of theirs is kept for longer than a day.
Pipberry has no way to delete a topic, and a rule that no code but garbage collection ever deletes or
overwrites a record of a log. A playground must not be the reason to weaken it.

## Decision

- Every day in UTC is a cluster of its own under a prefix of its own. At midnight the agent of the day is
  closed and one for the next prefix is started, with no tokens and no topics.
- The store deletes. A rule on the bucket has MinIO remove what is older than a day, which it does at
  midnight as well: what was written on one day goes when the next one is over, long after the last agent
  that knew of it is gone.
- The code that sets this rule is in the playground and not in the engine, and the playground takes no
  store but a MinIO next to it.

## Consequences

- A new day does not depend on the old one being deleted. If MinIO is late with it, that costs disk and
  nothing else.
- There are two days on the disk.
- Whoever writes across midnight is cut off and needs another token. The page says until when one is good.
- A bucket given to a playground is lost to everything else. It gets one of its own unless told otherwise.

## Alternatives considered

- One cluster whose topics keep records for a day: the names, the chains and the offsets of all visitors
  would stay for ever.
- Deleting the prefix from the program: a second place that deletes logs, one wrong prefix away from the
  wrong ones.
- Starting MinIO anew every night with an empty disk: everybody would be cut off while it starts, and a job
  that fails would go unnoticed until the disk is full.
