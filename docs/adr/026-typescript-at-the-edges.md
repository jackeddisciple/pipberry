# ADR-026: Go for the engine, TypeScript only at the edges

- Status: Accepted
- Date: 2026-12-11, refined 2026-12-28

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

The site came first, and settled how TypeScript is done here:

- One pnpm workspace with one lockfile at the root, Node LTS from `.nvmrc`, strict types, Biome for
  format and lint, Vitest for tests. `make ts-check` runs them all, and `make check` runs that.
- The site has no copies. Its pages are the Markdown files in `docs/`, read when it is built, so a page
  and the file next to the code cannot differ. What only the site has is the front page and the blog.
- Links are written for GitHub, relative and with `.md`. The build turns them into addresses of the
  site, and fails on one that leads nowhere.
- What is evidence is made by Go: tables, charts and counterexamples. TypeScript shows them and
  computes nothing.

## Consequences

- A Go user never needs Node to build or run Pipberry. Whoever changes it does, for `make check`.
- Retry and idempotency behavior can drift between SDKs; shared vectors guard it.
- Two toolchains to maintain, so TypeScript work starts only once the engine is stable.

## Alternatives considered

- Markdown copied into the site, by hand or by a script: two versions of every page, one of them stale.
- A site generator in Go such as Hugo: one toolchain less, but the SDK and the viewer need this one
  anyway, and share its lint rules and tests.
- Engine or parts of it in TypeScript: rejected, it splits the trusted core.
- No TypeScript at all: cuts off JavaScript users and browser tooling.
