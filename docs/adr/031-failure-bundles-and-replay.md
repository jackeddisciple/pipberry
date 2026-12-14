# ADR-031: Failures become bundles that replay by seed or by decisions

- Status: Accepted
- Date: 2026-12-14

## Context

A seed reproduces a run only on the build that ran it. A failure found by a campaign has to
outlive that build: replay on another machine, sit in a regression corpus that every pull
request replays, and later shrink to something a reviewer can read.

## Decision

- Traces are JSON lines and the run's hash is the SHA-256 of those bytes, so a saved trace
  checks itself. A text rendering is kept for people.
- Every draw that changes behavior is a decision keyed by (stream, site, call number). Scheduled
  chaos actions are decisions too, so a log can turn any of them off.
- A run can be driven from a decision log. Draws are still made, so streams stay aligned, and a
  missing decision takes its default: no fault, the shortest delay, the first choice. Driven by
  its full log, a run reproduces its seed exactly.
- A bundle holds the manifest, the scenario file, the decision log and the trace, compressed
  with zstd. It records the build (commit, Go, simulator version, dirty tree) and what the
  replay must show: the same violation, or a clean run once the bug is fixed.
- `pipberry sim replay` refuses a bundle from another build unless `--allow-build-mismatch` is
  passed. On the same build a replay with a different trace hash fails: something
  nondeterministic leaked in.

## Consequences

- zstd comes from github.com/klauspost/compress, already in the module graph through the AWS
  SDK; the standard library has no zstd.
- Changing a trace line changes every trace hash, so the cross machine hash goldens are
  regenerated with `make golden`.
- Bundles from older builds keep replaying by decisions, with their expected outcome checked
  but not their hash.

## Alternatives considered

- Hashing the text lines and converting to JSON for bundles: the conversion cannot tell a
  quoted value from a plain one, so a saved trace could not be checked against its hash.
- Keying decisions by draw position in a stream: free to compute, but any extra draw shifts
  every later key, which makes edited logs useless.
