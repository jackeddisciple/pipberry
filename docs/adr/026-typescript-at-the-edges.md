# ADR-026: Go for the engine, TypeScript only at the edges

- Status: Accepted
- Date: 2026-12-11

## Context

JavaScript developers and browsers are where many users meet a log. Splitting the trusted core
across two runtimes would lose the determinism analyzer, the shared simulator and single-binary
distribution.

## Decision

Go stays the only language of the engine. TypeScript is used only for:

- the client SDK (`sdk/ts`), which never touches the bucket and must pass the shared
  conformance vectors;
- the inspector viewer (`web/inspector`), a pure function of a trace file that makes no
  network calls, committed as a bundle and embedded with `go:embed`;
- the documentation site (`web/site`).

## Consequences

- A Go user never needs Node to build or run Pipberry.
- Retry and idempotency behavior can drift between SDKs; shared vectors guard it.
- Two toolchains to maintain, so TypeScript work starts only once the engine is stable.

## Alternatives considered

- Engine or parts of it in TypeScript: rejected, it splits the trusted core.
- No TypeScript at all: cuts off JavaScript users and browser tooling.
