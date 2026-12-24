# ADR-011: The verifier is an independent module with its own decoders

- Status: Accepted
- Date: 2026-12-22

## Context

The simulator, the reference model and the invariants all use the engine's own formats and keys.
A mistake in those is invisible to them: the code that writes a wrong byte also reads it. A bucket
also outlives the agents that wrote it, and whoever holds one should be able to check it without
trusting them.

## Decision

- `verifier/` is a Go module of its own. It is written from [the format document](../formats.md)
  and has its own JSON parser, segment reader, key parser and chain replay. It imports nothing of
  the engine, not even test helpers, and a test fails the build if it does. The only dependency is
  the AWS SDK, to read buckets.
- It judges what is stored and nothing else. It does not talk to agents and does not believe
  hints, listings or time stamps where the chain says otherwise.
- It cannot write. The S3 client refuses every method but GET before anything is sent.
- The engine does not import it either. `pipberry verify`, simulation campaigns and tests run
  `pipberry-verify` as a program and read its JSON report. A module dependency would need a
  `replace` line, which breaks `go install` and everyone who imports the SDK.
- Every rule has a code, V-01 to V-22, that does not change its meaning. One broken object is
  reported once, where it is, and replay goes on from the best state known.
- What it catches is measured. A corpus damages simulated buckets in 71 ways, and CI fails unless
  each is reported with exactly the expected codes and undamaged buckets with none.

## Consequences

- Two implementations must agree on every byte. A format change is made twice, and one that is
  made only once fails the simulator's sampled audits.
- `pipberry verify` needs both programs. `make build` puts them side by side, and without the
  second the command says so and exits 3.
- A mistake in the format document itself can still be in both.

## Alternatives considered

- A package that shares `internal/format`: far less code, and blind to the mistakes that matter
  most here.
- Another language: more independent, but a second toolchain for everyone who wants to check a
  bucket. Separate code written from the document gives most of the benefit.
- An audit built into the agent: it would use the engine's memory and could not check a snapshot
  or a bucket whose agents are gone.
