# ADR-039: Pruned chains keep milestones

- Status: Accepted
- Date: 2026-12-23

## Context

A commit chain grows by one record per commit, for good. Checkpoints already give the state and
the data below them, so old records could go. But two rules of the protocol rest on records never
going away:

- a create at a filled slot is refused, which is what fences a writer whose view is old;
- a 404 past the head proves the end of the chain, which is what a reader's freshness rests on.

After a delete, an agent that slept through it could create an epoch change in the empty slot,
believe that it owns the group and acknowledge records into nowhere. A reader could take a slot
from last month for the end of the log.

## Decision

- Pruning is off unless the cluster was created with it: `gc.prune_chain: true` at the first start
  writes `prune_stride` (256) into `cluster.json` as format 2. It cannot be turned on later, as agents already
  running would not know. Agents go by the cluster record, not by their config, and those that
  predate it refuse format 2.
- Some records are never deleted: genesis, every epoch change, and every record whose generation
  the stride divides, called a milestone.
- Any other record at `g` may be deleted only once the first milestone after it is at or below the
  third newest checkpoint, and never while it or an older record holds live data
  [inline](016-inline-commits.md).
- A 404 at `g` counts only if that milestone, read **after** it, is a 404 too. The milestone never
  goes away, so if it is missing now, `g` had not been pruned when it was read. If it exists,
  `g` is read once more, as the log may just have grown past it. Still missing means pruned: the
  view is old, so start over from the newest checkpoint. Recovery and readers do this whenever they
  reach the end of the chain.
- A writer reads the milestone after its epoch change has landed and before it serves. If it
  exists, the change may be a zombie in a pruned slot, and the chain is read again.
- An owner's appends, trims and seals need no check. Only an epoch change by another agent can come
  between two of its records, and those are never deleted, so the slot refuses it as before.
- Only a late takeover can put a different record into a pruned slot, and it links to the record
  before it like the real one did. So a record that does not link to the one just replayed means
  that the view is old, not that the log is damaged: start over from the newest checkpoint, and
  report `corrupt_chain` only if that keeps happening.
- An owner in doubt about its own create that finds a takeover in the slot reads the milestone
  before it believes it. If it exists, the create may have landed and been pruned: the answer is
  `UNKNOWN_RESULT`, and the chain is read again.
- A checkpoint may link only to one that is still there. The pruner deletes those that nothing leads
  back to, so the first checkpoint after a recovery, or after others may have written some, links to
  the newest one in the bucket.

## Consequences

- No clock is involved. An agent may sleep for a year and still find out.
- Reaching the end of a prunable chain costs one more GET, so an idle reader sends twice as many.
  A cluster without pruning pays nothing and its bytes do not change.
- About 1 record in 256 stays, plus one per change of owner.
- A delayed create can still land in a pruned slot. Whoever comes across it starts over, the pruner
  steps past it, and the verifier reports such a zombie as a warning (V-18).
- Up to three checkpoints in a row may turn out bad before the log can no longer be read. The
  pruner checks all three first.

## Alternatives considered

- **Delete everything below the newest checkpoint and rely on it being "far below".** That is a
  bet on how long a process can sleep or a request can be delayed, which nothing bounds.
- **Overwrite old records with a small tombstone.** The slots stay filled and nothing else has to
  change, but it saves few objects, costs a write each, and gives the collector the right to
  overwrite the chain.
- **A floor object that says where the log starts.** One more key that everyone has to read after
  each 404, and it is mutable: a stale copy or a lost update brings the problem back.
- **Leases or a longer grace.** Clocks again.
