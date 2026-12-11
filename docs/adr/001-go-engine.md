# ADR-001: Go as the implementation language of the engine

- Status: Accepted
- Date: 2026-12-11

## Context

The engine (agents, sans-I/O core, formats, store adapters, simulator, verifier, provider lab,
CLI) decides correctness. It must ship as static binaries, talk to every S3-API provider through
a mature SDK, and run unchanged inside a deterministic simulator.

## Decision

Everything that decides correctness or writes bytes to a bucket is written in Go. The Go
version is pinned in `go.mod` and CI uses the same file.

## Consequences

- One static binary for macOS and Linux, amd64 and arm64.
- aws-sdk-go-v2 covers MinIO, Cloudflare R2 and AWS S3 behind one adapter.
- Go randomizes map iteration and makes goroutines cheap, so the core needs explicit rules:
  sorted-key iteration, no goroutines, and all time and randomness through an injected
  environment. A custom analyzer enforces them.
- The verifier is a second Go module, so independence comes from separate decoders and an
  import guard rather than from a second language.

## Alternatives considered

- Rust: strong determinism story, but a slower path to a working S3 adapter and simulator for a
  solo builder.
- Java or Kotlin: mature ecosystem, but heavier deployment and no single static binary.
