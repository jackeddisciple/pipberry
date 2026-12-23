# ADR-037: Checkpoint manifests carry commit times and stand in for the log

- Status: Accepted
- Date: 2026-12-23

## Context

A reader that starts cold replays its group from the first record, one GET per commit since the
topic was made, although each checkpoint already lists the appends since the one before
([ADR-012](012-checkpoints-are-derived.md)). Those lists lack one thing the log has: when a commit
was made. Record timestamps and retention by age both need it, and garbage collection needs the
lists for groups whose log was pruned.

## Decision

- Checkpoint format 2 adds `created_ms` to every commit of a manifest. Agents write format 2 and
  read both. Everything else about a checkpoint is unchanged, so it is still derived from the
  chain alone.
- `internal/core/manifest` loads a group from its checkpoints: it lists `ckpt/`, reads from the
  newest back until the manifests reach every live offset, checks the newest one against the
  record it names, and replays only the records after it.
- A manifest that does not continue the next one, or is of format 1 where times are needed, ends
  that walk. The load then goes back to a checkpoint the last manifest passed over, or starts from
  the older one, and from genesis in the end, so a gap costs requests and never an answer.
- Readers and the collector use the same loader. Recovery keeps its own path: a writer needs the
  state only, not the history.

## Consequences

- A cold reader costs one LIST, a GET per checkpoint back to the log start and at most one
  checkpoint interval of records, instead of a GET per commit ever made.
- Groups with checkpoints of format 1 are loaded as before until retention or 1,000 new commits
  per live checkpoint have moved past them.
- An older agent rejects a checkpoint of format 2 and falls back to an older one or to genesis.
  That is slow and safe, so agents can be upgraded one at a time.

## Alternatives considered

- Times from the segment header: one GET per segment to plan retention, and the segment is made
  before its commit.
- Filling gaps from the log record by record: another path to test, for a case that heals itself.
