# ADR-045: Version 1.0 of the specification

- Status: Accepted
- Date: 2026-12-28

## Context

The contract, the formats and the protocol pages said "draft" and "every guarantee is a target". By now
every guarantee has an invariant, a planted bug and a test ([traceability](../evidence/traceability.md)),
and the format has been stable since inline blocks. Whoever builds on a bucket needs to know that these
pages do not shift under them.

They had shifted already, only the other way round: the code moved and the pages did not. Reading them
against the code found a memory figure that was 2.6 times too large, trims that "nothing in the server"
asked for, producer rules that topics did not record, two results the contract never named, and a promise
to label writes on an unsupported store, which nothing ever did.

## Decision

`docs/correctness.md`, `docs/formats.md` and all of `docs/protocols/` are the specification, at version 1.0.

- Each page begins with its version. [`docs/spec.sum`](../spec.sum) holds the version and SHA-256 of each.
  A test fails if a page changes under the version it had, and `make evidence` refuses to write it down.
- The second number goes up when agents, readers and buckets of the version before still get along with
  it: a clarification, an addition, a stronger promise. The first goes up when a promise gets weaker or an
  old agent can no longer share the bucket. That takes a decision record.
- Numbers on these pages are compared with the constants of the code by a test, and so is the list of
  results.
- What a version said is in the repository's history: the commit that last changed its line in `spec.sum`.

The version of a page is not the `format` number in an object. That one still goes up whenever bytes
change, golden files and all.

## Consequences

- A typo costs a version. That is cheap, and simpler than a rule for what counts as a typo.
- 1.0 of the specification is not 1.0 of Pipberry. Until that release the programs, their flags and the
  API may still change.
- Sentences without a number can still go stale. Only reading them helps, and a change of version is the
  time to do it.

## Alternatives considered

- One version for all pages: a change of the liveness layer would look like one of the formats.
- A copy of every frozen version in the repository: the history has them, and two copies of a page is how
  one of them gets old.
