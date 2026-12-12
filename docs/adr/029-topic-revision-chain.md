# ADR-029: Topic configuration as a hash-linked revision chain

- Status: Accepted
- Date: 2026-12-12

## Context

A topic's partition count decides which commit groups exist, its record limit bounds what a
writer accepts, and its producer window and expiry decide whether a sequence in a group's chain
is valid. Every agent, reader and verifier must agree on all of it, without a metadata service
and without trusting local memory. Configuration also changes: partitions grow and retention
is tuned.

## Decision

- Topic configuration is a chain of revisions at `topics/<topic>/rev-<rev:010>.json`, each
  created once with `If-None-Match: *` and never modified. Revision `n + 1` names revision
  `n` and the SHA-256 of its stored bytes.
- The latest revision is found by GET probes of `rev-<n+1>` until 404. LIST only discovers
  topic names.
- `cluster`, `topic`, `topic_id`, `cg_size` and the producer rules never change. Partitions
  only grow. Retention and the record limit may change.
- The producer window and expiry are recorded in revision 1 and fixed for the life of the
  topic, because they are chain rules: changing them would change which records are valid.
- Creating a topic writes revision 1, then a genesis record for each group. Revision 1 is the
  declaration; a group whose genesis is missing is created on first use, so a crash between
  the two steps leaves nothing to repair.
- `cluster.json` is created once and read back at start, so an agent never writes under a
  prefix that belongs to another cluster.
- Ambiguous creates are retried with identical bytes and settled by reading the key back, as
  for commit records.

## Consequences

- Concurrent alters of one topic cannot both win: the loser's create gets 412 and reads a
  revision that is not its own.
- Describing a topic costs one GET per new revision plus one probe. Revisions are few.
- A corrupt or non-canonical revision stops the topic, never silently falls back.
- The verifier can check revisions independently: contiguous, linked, partitions never
  decreasing (V-02).

## Alternatives considered

- One mutable `topic.json` updated with `If-Match`: loses history, needs the newer primitive
  and inherits ETag differences across providers.
- Configuration inside each group's genesis: partition growth would need a record in every
  group, and nothing would name the set of groups.
