# Progress

## Current
Version: 0.0.4
Spend to date: $0
Next: commit deadline and the Uncertain state, then ownership changes, takeover and the
simulator.

## Fixes since 0.0.4 (2026-12-12)
Fixed: topic alters of the record limit reach open groups; the Go SDK reports never-sent
records as not sent rather than unknown, refuses records over 8 MiB locally, caps batches at
8 MiB and reports known outcomes after a context ends; the CLI checks partitions against the
topic before sending (a wrapped --partition wrote to partition 0, a bad line left its
neighbours written); debug chain no longer guesses producer rules on a read error.
Added: not_sent conformance category and an oversized-record vector; API-level test that
nothing is visible or acknowledged before its commit exists.
Requests used: MinIO only.
Open issues: a writer that halts (a refused store call, an impossible slot) stays halted
until the agent restarts; reopening it safely needs the recovery and takeover work.

## 0.0.4 (2026-12-12)
Shipped: Connect API in protobuf with Buf lint, format, drift and breaking checks; topic
revision chain and catalog machine; cluster record; single-agent mode with lazy group open,
geneses at topic creation and recovery of every chain on restart; Connect handlers over
HTTP/1.1 and h2c with a bearer token stub; YAML config with env overrides; cobra CLI (dev,
server start, topic, produce, consume, partition describe, status, storage check, debug
chain); read-only directory store; Go SDK producer, consumer and admin; 17 conformance
vectors; read-your-acks on the same agent. Also folds in the reader and writer fixes made
after 0.0.3.
Numbers: kill -9 acceptance on MinIO returns identical bytes and continues offsets; 600
records across an agent restart, on memory and MinIO, each acknowledged record exactly once
at its offset; coverage server 86%, topics 90%, reader 94%, writer 94%, config 90%, sdk 92%,
cli 91%, profiles 100%; every mutation tried on SDK retries, hint routing and the ack hint
caught.
Requests used: MinIO only.
Decisions: ADR-014 (Connect API now, Kafka wire protocol deferred); ADR-029 (topic revision
chain); produce and fetch outcomes in the body, admin errors as Connect codes; the SDK reports
a refusal after an ambiguous attempt as unknown rather than reusing the sequence.
Open issues: a restart continues at the same epoch, so two agents started with one ID on one
bucket cannot both commit but halt each other's writers (takeover with an epoch bump is next); `read.cache` is per group, not per agent; a producer
caches the partition count for its lifetime; `sim` and `verify` answer "not yet implemented";
the TypeScript SDK has generation configured but no runner for the conformance vectors.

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
