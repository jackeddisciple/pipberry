# Progress

## Current
Version: 0.0.2
Spend to date: $0
Next: sans-I/O core (events, effects, machine interface, scripted driver, runtime), then the
single writer and reader.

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
