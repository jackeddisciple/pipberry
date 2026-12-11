# Progress

## Current
Version: 0.0.1
Spend to date: $0
Next: store interface, outcome taxonomy and the in-memory store.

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
