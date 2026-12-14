# Progress

## Current
Version: 0.0.8
Spend to date: $0
Next: more scenarios on the simulator (split brain, paused owner, clock chaos, slow and
throttled store, outages), failure bundles with replay and minimize, then automatic failover.

## 0.0.8 (2026-12-14)
Shipped: deterministic simulator in `internal/sim`: entropy tree of named splitmix64 streams
with a decision log, scheduler on virtual time with seeded tie breaks, trace hash, node clocks
with drift, jumps and reboots, processes hosting the real machines (crash, restart with
recovery, pause, slow, budget refusals), scheduled store with latency, timeouts and every
fault kind, network with partitions and half-open links, simulated agents with the server's
glue, producers, consumers and an operator, a quiet period, online and end-of-run invariant
checks; Buggify sites in the core with the catalog in `internal/env`; scenarios SC-01, SC-03,
SC-04 and SC-05 with swarm style draws; `pipberry sim scenarios|run` with `--trace`, `--dump`
and parallel sweeps; `make sim-smoke` in CI and `make sim-nightly` on a schedule; ADR-030.
Fixed: a stale owner refused a later sequence as out of order from its pending queue rather
than checking the chain (found by SC-04 at 1 in 5,000 seeds).
Numbers: one seed gives one trace hash over 1,000 seeds of every scenario, each run twice;
80,000 more runs (20,000 fresh seeds per scenario) clean, the last 40,000 covering 131
million events, 174,000 injected store faults and 85,000 takeovers; 300 runs with every
buggify site at 30% and owner crashes clean; a store without atomic creates is caught; every
wired buggify site fires; 1,350 to 2,300 seeds per minute per core; make check, the MinIO
suite, the kill -9 acceptance run and every fuzz target green; coverage sim 91%, env 97%,
runtime 96%, writer 95%, cli 91%.
Requests used: in-memory store and MinIO only.
Decisions: ADR-030 (the simulator hosts the real machines over a scheduled store);
probabilities are integer parts per million; a run ends only when every group has a genesis;
a gap behind a batch in flight is a doubt like any other sequence refusal.
Open issues: scenarios SC-02 and SC-06 to SC-14 are not written yet; no failure bundles,
replay or minimize; `gc.eager` waits for the GC executor; clock skew is modelled but no
scenario uses it yet; ownership still moves only by restart, takeover or handoff; `verify`
answers "not yet implemented".

## 0.0.7 (2026-12-13)
Shipped: ownership package and decision table; restart fences the earlier incarnation with an
epoch change; takeover with dueling claims settled by create-if-absent; step-down on any
higher epoch via 412, idle probes and reads; graceful handoff with seal and min dwell; head
reread before linking; stale owners confirm sequence refusals against the chain; multi-agent
mode with TakeOverPartition and HandOffPartition RPCs, SDK calls and `partition
takeover|handoff`; checkpoint format v1 (ADR-012), background checkpoint writer, recovery from
the newest matching checkpoint with fallback and distrust; hint writer with If-Match; request
budget guard with a reserve for deciding reads (ADR-027 accepted); boundary fault matrix with
generated evidence; slot-filled GC rule; ADR-004 accepted.
Numbers: the fencing property holds under 15 kinds of store fault at 10,000 seeds per kind
(150,000 runs of three agents); cold recovery of a 1,251-record chain with a checkpoint at
1,000 reads the checkpoint and the 251 records after it (1 LIST, 203 GETs, 52 probes);
recovery equal with and without checkpoints; INV-12 through crashes; all 15 boundary rows
green; two agents moving a group under load on memory, faulty memory and MinIO, each
acknowledged sequence once at its offsets; 10 fuzz targets clean for 1m each (32.5M
executions); coverage writer 94%, recovery 97%, ownership 100%, chain 98%, gc 100%, store 95%,
format 97%, server 86%, sdk 92%, cli 91%.
Requests used: MinIO only.
Decisions: ADR-004 accepted (epoch fencing); ADR-012 (checkpoints are derived); ADR-027
accepted (zero required spend); core knobs are off at zero and turned on by the agent; a
fenced writer refreshes on demand rather than probing; describe from a fenced agent shows its
last view of the chain.
Open issues: no heartbeats or rendezvous assignment, so ownership moves only on a restart, a
takeover or a handoff; an agent does not hand off its groups when it shuts down; the GC
planner and executor beyond the slot-filled rule; budgets are per run, not per month; `sim`
and `verify` answer "not yet implemented".

## 0.0.6 (2026-12-12)
Shipped: bug fixes and improvements. A writer adopts its own earlier genesis instead of fencing
itself; a halted writer answers an ambiguous commit's clients with UNKNOWN_RESULT at the
deadline; the agent reopens a group whose recovery halts after the open timeout; `debug
recover --timeout`; `debug chain --dir` reads snapshots without `cluster.json` again (a 0.0.5
regression); the partition state docs list every phase.
Numbers: 5 new tests, each failing before its fix; make check, the MinIO suite and CI green.
Requests used: MinIO only.
Open issues: unchanged from 0.0.5.

## 0.0.5 (2026-12-12)
Shipped: hint record (ADR-013); recovery run and machine (hint, checkpoint list, LIST head
discovery, 32 parallel GETs, probes, validated replay, halts on corruption, holes and
refusals); writers open groups through recovery; commit deadline and the Uncertain state,
settled by rereading the chain and resending identical bytes; an Alert effect with the records
and a state dump on every halt, logged by the agent; segment intents checked before a commit
is built; producer window and expiry decided again at commit time; the agent retries a group
whose recovery halted; Runtime.Stop; `debug recover`; SDK out of order and unknown producer
errors with 3 new conformance vectors (21 in all). Also folds in the fixes made after 0.0.4:
record limit alters reach open groups, the SDK reports never-sent records as not sent and caps
records and batches at 8 MiB, the CLI checks partitions against the topic, and debug chain no
longer guesses producer rules.
Numbers: recovery equals the reference model at about 12,000 crash points over 500 random
workloads; INV-06 holds over 10,000 random retry schedules (5 s, 104,840 sequences, 7,428
writer crashes, 2,467 uncertain episodes, no other alert); every row of the commit outcome
table has its own test; all 10 mutations tried on resolution, producer rules and retries
caught; end to end crash and retry on memory, faulty memory and MinIO; SDK producers through
3 agent restarts on a faulty store; 9 fuzz targets clean; coverage recovery 98%, writer 95%,
runtime 96%, reader 95%, format 96%, refmodel 100%, sdk 93%, cli 90%, server 86%.
Requests used: MinIO only.
Decisions: ADR-009 (ambiguity by identical retry), ADR-013 (the hint is advisory), ADR-017
(idempotent producers); the deadline answers UNKNOWN_RESULT but never gives up the slot, which
is only decided by the chain.
Open issues: a restart continues at the same epoch and assumes its previous incarnation's
requests have settled (takeover is next); a writer that halts after it opened stays halted
until the agent restarts; checkpoints are not written, so recovery replays from genesis;
budget refusals are specified but not enforced; `sim` and `verify` answer "not yet
implemented".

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
