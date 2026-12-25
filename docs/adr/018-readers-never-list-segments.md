# ADR-018: Readers never list segments

- Status: Accepted
- Date: 2026-12-12

## Context

Segments are uploaded before their commit and stay in the bucket when the commit loses its
slot, the writer crashes or a takeover fences it. Such orphans are well formed: valid blocks,
valid hashes, and intents that name a real `(cg, gen)`. A reader that found data by listing
`seg/` would have to tell orphans from committed segments, and any mistake would serve data
that was never acknowledged, or serve it twice. LIST is also eventually consistent on some
providers and costs a class A request per page.

## Decision

- Readers discover data only through block references in validated commit records. They never
  list, scan or guess keys under `seg/`.
- A block is read with one ranged GET of the exact range in its commit entry, together with those
  right next to it (since 0.1.7). Its SHA-256 and its topic, partition, producer, sequence and
  record count must match that entry, each block for itself.
- LIST of `log/` is used only as a hint on cold start. GET probes of `log/<head+1>` decide
  where the chain ends.

## Consequences

- An orphan segment can never be served, whatever its intents say. Tests plant orphans that
  name the very slots a writer will fill, plus a detached record far past the head, on memory
  and on MinIO, and check that none of it is returned.
- Serving any offset needs its commit record. Cold readers pay one LIST plus a GET per record
  until checkpoints exist.
- Orphans are left to garbage collection, which reasons about them through the slot-filled
  rule rather than by reading them.

## Alternatives considered

- Listing segments and filtering by intents: an intent says what a writer hoped to commit,
  not what was committed, so orphans with valid intents pass the filter.
- A per-segment manifest or committed marker: another mutable object to keep consistent with
  the chain, which is exactly the coordination the chain removes.
