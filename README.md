# pipberry

A simulation-first, object-storage-native distributed log.

Records and authoritative metadata both live in object storage. Each commit group is a chain
of numbered objects, and generation `g+1` is created exactly once with `If-None-Match: *`.
That single primitive gives ordering, fencing and crash recovery without a separate metadata
service.

> Status: experimental, pre-alpha. Nothing here is production ready.

## What works

- Formats: canonical JSON commit records and segment format v1, with goldens and fuzzing.
- A reference model that checks every chain rule.
- Storage layer: an S3 adapter for MinIO, R2 and AWS S3; a deterministic in-memory store with
  broken-provider profiles and fault injection; and a 44-case conformance suite for
  capabilities C1 to C7.
- Sans-I/O core: protocol logic as pure state machines, run by a scripted driver in tests and
  a real runtime in production, with a linter that keeps clocks and randomness out.
- Single writer: batching, segments with intents, pipelined commits, idempotent producers, and
  identical retries with read-back for every ambiguous outcome. 10,000 random streams match
  the reference model.
- Reader: head discovery from the chain alone, hash-checked ranged reads, an LRU cache, cached
  and fresh modes, and long poll. Tested end to end on memory and MinIO.

## Develop

Requires Go 1.27+ and [golangci-lint](https://golangci-lint.run) v2. Docker is needed only for
`make test-int`.

```sh
make check      # gofmt, vet, lint, pipberrylint, tidy, race tests
make test-int   # conformance, commit chain and end to end reads on MinIO in Docker
make fuzz       # every fuzz target, 1m each
make build      # bin/pipberry and bin/pipberry-verify

bin/pipberry storage check --memory stale-get   # see a broken store get caught
```

## Docs

[Correctness contract](docs/correctness.md) · [Commit protocol](docs/protocols/commit.md) ·
[Read protocol](docs/protocols/read.md) · [Core and runtime](docs/core.md) ·
[Formats](docs/formats.md) · [Storage](docs/storage.md) · [Decisions](docs/adr) ·
[Changelog](CHANGELOG.md)

## License

MIT
