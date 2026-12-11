# pipberry

A simulation-first, object-storage-native distributed log.

Records and authoritative metadata both live in object storage. Each commit group is a chain
of numbered objects, and generation `g+1` is created exactly once with `If-None-Match: *`.
That single primitive gives ordering, fencing and crash recovery without a separate metadata
service.

> Status: experimental, pre-alpha. Nothing here is production ready.

## Develop

Requires Go 1.27+ and [golangci-lint](https://golangci-lint.run) v2.

```sh
make check   # gofmt, vet, lint, tidy, race tests
make fuzz    # every fuzz target, 1m each
make build   # bin/pipberry and bin/pipberry-verify
```

## Docs

[Correctness contract](docs/correctness.md) · [Commit protocol](docs/protocols/commit.md) ·
[Formats](docs/formats.md) · [Decisions](docs/adr) · [Changelog](CHANGELOG.md)

## License

MIT
