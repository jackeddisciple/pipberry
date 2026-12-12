# Progress

## Current
Version: 0.0.3
Spend to date: $0
Next: commit deadline and the Uncertain state, recovery from a checkpointless chain, then
ownership changes and takeover.

## Fixes since 0.0.3 (2026-12-12)
Fixed: a reader could halt on a valid chain when a listed record vanished during a multi-page
cold start (two probes raced); a reader halt failed waiting fetches in map order.
Added: owner hint on writer NOT_OWNER; command-level pipberrylint tests; a 300-seed cold-start
property test with vanishing records.
Numbers: every core map iteration rechecked, none left where order reaches an effect; full
suite three times under -race and every fuzz target clean before the fixes.
Requests used: MinIO only.
Open issues: the producer window and expiry are fixed at their defaults until topic
configuration records them; a seal's successor is not yet offered as an owner hint.

## 0.0.3 (2026-12-12)
Shipped: sans-I/O machine interface with closed event, effect and result code sets; scripted
driver; production runtime (actors, executor pools per op class, timers, byte backpressure);
pipberrylint v0 in make check and CI; producer table; engine chain state; single writer
(batching, segments with intents, pipelined commits, identical retries and read-back); reader
(cold-start LIST plus probes, offset index, hash-checked ranged reads, LRU cache, cached and
fresh modes, long poll); end to end suite on memory, faulty memory and MinIO.
Numbers: identical effect logs under both drivers; 10,000 random produce streams with shuffled
completions match the reference model exactly (6 s, 36 s under -race); writer outcome table
covered row by row and every mutation of a resolution path caught; chain state agrees with the
reference model on every verdict across random rule breaks; coverage core 100%, chain 98%,
runtime 96%, reader 94%, writer 93%; e2e passes repeatedly under -race on memory and MinIO.
Requests used: MinIO only, locally and in CI. No paid provider touched.
Decisions: ADR-002 (accepted), ADR-018 (accepted).
Open issues: no commit deadline or Uncertain state yet, so an ambiguous create retries
indefinitely; writers start from genesis or a chain handed to them (no recovery or takeover);
cold readers replay from genesis until checkpoints exist.

## 0.0.2 (2026-12-12)
Shipped: store interface, outcome taxonomy, billing classes and request counter; env package;
capability profiles with the unsafe gate; authoritative-key guard; deterministic memory store with
five profiles and fault rules; 44-case conformance suite and the commit chain workload; S3 adapter
on aws-sdk-go-v2; MinIO in compose with make test-int and a CI job; pipberry storage check.
Numbers: broken profiles fail exactly their cases; chain survives 200 random fault schedules
(about 1,200 retries, 140 read-backs); MinIO passes 41 of 44 (3 need quorum control); MinIO
request counts equal both the wire count and the projection.
Requests used: MinIO only, locally and in CI. No paid provider touched.
Decisions: ADR-015 (proposed).
Open issues: R2 conformance smoke not run (needs a human-set spend flag and budget guard); the
quorum-loss cases can only run in memory; providerlab measurements still to come.

## 0.0.1 (2026-12-12)
Shipped: repository scaffold with CI; correctness contract and commit protocol draft; reference
model for every record kind and the producer table; canonical JSON, commit record codec, segment
format v1, keys and identifiers; golden snapshot; end-to-end bucket replay test.
Numbers: every single-bit flip and every truncation of the golden segment detected; 7 fuzz
targets clean over 13 minutes (about 61 million executions); 1,000 random end-to-end workloads replay exactly.
Requests used: none, no provider touched.
Decisions: ADR-001, 003, 004 (proposed), 005, 007, 008, 026, 027 (proposed).
Open issues: compression (codec 1) is reserved and rejected; checkpoint, hint, topic and offset
schemas are still to be defined.
