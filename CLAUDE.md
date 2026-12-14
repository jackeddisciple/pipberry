# Pipberry: rules for every session

## What this is
Object-storage-native distributed log. The engine is Go; protocol logic is a sans-I/O
core (internal/core): pure state machines driven by events, returning effects.
TypeScript is used only in sdk/ts, web/inspector and web/site.
Contract: docs/correctness.md. Formats: docs/formats.md. Protocols: docs/protocols/.
Decisions: docs/adr/. Progress: PROGRESS.md.

## Correctness non-negotiables
- The commit point is the create-if-absent of cg/<cg>/log/<gen>.json. Never acknowledge
  before it returns 200 or a read-back proves it is ours.
- A timeout, reset, 5xx or budget refusal is AMBIGUOUS, never a failure. Retry the
  identical bytes at the same generation, or read back. Never re-number a batch.
- Never overwrite or delete authoritative keys (log/, ckpt/, topics/, groups/) outside
  the GC and pruning code paths.
- The chain is the only authority. Never trust hint.json, LIST results or local memory
  for ownership, epochs or offsets.
- Offsets are assigned only when building a commit record from the head.
- A commit at (cg, gen) may reference a segment only if the segment's intents list (cg, gen).
- Readers never discover data by listing seg/.

## Determinism rules (internal/core, internal/check/refmodel, internal/sim)
- No time.Now/Sleep/After/Tick/NewTimer: use env.Now() and SetTimer effects.
- No math/rand or crypto/rand: use env.Rand().
- No goroutines, channels, select, sync primitives, os, net or syscall.
- Never range over a map where order affects output: iterate sorted keys.

## Language boundary
- Protocol logic, formats, the verifier, the simulator and anything that writes to a
  bucket are Go only.
- The verifier is its own module and never imports engine packages.

## Zero-cost rules
- Never run a command that can spend money. Paid providers need an explicit spend flag
  that only a human sets.
- Continuous runs use MinIO, never R2. Standard GitHub-hosted runners only.

## How to work
- Read PROGRESS.md first. Plan before editing: files, tests, risks.
- Write tests first and show they fail for the right reason.
- Run `make check` before calling anything done.
- Never weaken, skip or delete a failing test, invariant or lint rule to get green.
- Format change => bump the version if bytes change, update goldens, docs and an ADR.
- No new dependency without a one-line reason. No dependencies in internal/core.
- Keep comments sparse: explain why, not what.
- Update PROGRESS.md when a piece of work lands.

## Commands
make check | make test | make lint | make fuzz FUZZTIME=1m | make golden | make build
