# Changelog

All notable changes to this project are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses
[Semantic Versioning](https://semver.org/). Everything before 1.0.0 is experimental.

## [0.0.1] - 2026-12-12

First tagged snapshot: the foundation everything else builds on. Nothing here talks to an
object store yet; this release pins down what correct means and the exact bytes Pipberry
will write.

### Added

**Repository and tooling**
- Go module `github.com/jackeddisciple/pipberry` (Go 1.27) with the full package layout:
  sans-I/O core (`writer`, `reader`, `ownership`, `recovery`, `producer`, `gc`), `format`,
  `env`, `store` (+ `s3`, `memory`), `storetest`, `runtime`, `liveness`, `server`, `sim`,
  `check`, `providerlab`, `bench`, the Go SDK and the `pipberrylint` analyzer.
- `pipberry` CLI entry point with `version` (`--json`) and the command surface stubbed.
- `verifier/` as a separate Go module with its own `pipberry-verify` binary and stable exit
  codes, plus tests that fail if it ever imports the engine or any dependency other than the
  standard library and the AWS SDK.
- Makefile as the single entry point: `check`, `test`, `lint`, `tidy-check`, `fuzz`, `golden`,
  `cover`, `build`, with placeholders for targets of later subsystems. Loops fail correctly
  under GNU Make 3.81 (macOS).
- golangci-lint v2 config (errorlint, exhaustive, gocritic, revive, unparam and more).
- GitHub Actions CI on standard runners: gofmt, vet, lint, tidy, race tests for both modules,
  build, and a fuzz smoke job over every fuzz target.

**Design documents**
- Correctness contract (`docs/correctness.md`): system model, store capabilities C1 to C7,
  guarantees G1 to G9, client-visible results, non-guarantees, safety versus liveness.
- Commit protocol v0.1 (`docs/protocols/commit.md`): key layout, record kinds and validity
  rules, append path, outcome resolution, ownership and fencing, idempotent producers, writer
  states.
- Format specification (`docs/formats.md`) with golden vectors kept in sync by tests.
- ADR template and decisions: ADR-001 Go engine, ADR-003 commit point, ADR-004 epoch fencing
  (proposed), ADR-005 single owner, ADR-007 encodings, ADR-008 offsets at commit,
  ADR-026 TypeScript at the edges, ADR-027 zero required spend (proposed).
- Working rules for contributors and a progress log.

**Formats (`internal/format`)**
- Canonical JSON encoder and parser: RFC 8785 restricted to integers, UTF-16 key ordering,
  minimal escaping, rejection of duplicate keys, floats, out-of-range integers, lone
  surrogates, invalid UTF-8 and excessive nesting. Strict decoding requires a byte-exact
  re-encode.
- Commit records for every kind (`genesis`, `append`, `epoch_change`, `seal`, `trim`) with a
  strict codec, structural validation and clear errors for unsupported versions.
- Segment format v1: header with intents, CRC32C-framed blocks, varint records (null keys,
  headers, timestamp deltas), footer index with per-block SHA-256 and trailing magic.
  Single-block reads verify SHA-256 before decoding. Decoded keys and values alias the input.
- SHA-256 and CRC32C helpers, object key layout (20-digit generations, inverted checkpoint
  keys via nines' complement, hourly segment prefixes) with parsers, ULID attempt IDs and
  UUID producer IDs.

**Reference model (`internal/check/refmodel`)**
- Pure, deterministic model of one commit group: head and hash, epoch, owner, seal state,
  per-partition next offset and log start.
- Enforces every chain validity rule with a specific error: hash links, generations, epochs,
  ownership, seal, unknown partitions, offset contiguity, segment intents and footer matches,
  producer sequences, trim bounds. Rejected records leave the state untouched.
- Producer table with a dedup window of 5 batches, DUPLICATE answers with original offsets,
  out-of-window duplicates, out-of-order and unknown-producer verdicts, and 7-day expiry
  measured in commit time.

### Testing
- Unit and table tests for every package, record kind and rejection path.
- Property tests (rapid): canonical JSON, key ordering, ULID ordering, commit and segment
  round trips, random valid chains checked against an independent shadow model, random
  single-rule violations rejected with their exact error, deterministic replay.
- Fuzz targets for every decoder: canonical JSON, commit records, segments, blocks, segment
  headers, record payloads and object keys. Each requires decode then re-encode to reproduce
  the input. All clean over 13 minutes and about 61 million executions.
- Exhaustive corruption tests: every truncation and every single-bit flip of a segment is
  detected.
- Golden snapshot under `testdata/formats/snapshot`: a six-record chain using every record
  kind plus the segment it references, laid out as bucket keys, checked byte for byte and
  against the vectors printed in the docs.
- End-to-end bucket replay: real segments and commit records written with create-if-absent,
  replayed from the bucket alone to the writer's exact state; orphaned segments can never be
  committed; corruption in the chain or in a referenced segment stops replay.

[0.0.1]: https://github.com/jackeddisciple/pipberry/releases/tag/v0.0.1
