# pipberry

A simulation-first, object-storage-native distributed log.

Records and authoritative metadata both live in object storage. Each commit group is a chain
of numbered objects, and generation `g+1` is created exactly once with `If-None-Match: *`.
That single primitive gives ordering, fencing and crash recovery without a separate metadata
service.

> Status: experimental, pre-alpha. Nothing here is production ready.

## Quickstart

```sh
make build && export PATH=$PWD/bin:$PATH
pipberry dev &                                   # one agent on :9090, in memory
pipberry topic create orders --partitions 4
pipberry produce orders --file examples/orders.jsonl
pipberry consume orders --partition 0 --from beginning
pipberry partition describe orders 0
```

`pipberry dev --minio` runs the same agent on local MinIO (`make minio-up`). From Go:

```go
client, _ := pipberry.Dial(ctx, "http://localhost:9090")
p := client.Producer("orders", pipberry.ProducerOptions{})
offset, err := p.Send(ctx, pipberry.Record{Key: []byte("order-42"), Value: body}).Wait(ctx)
```

## What works

- Formats: canonical JSON commit records, topic revisions and segment format v1, with goldens
  and fuzzing. A reference model checks every chain rule.
- Storage: an S3 adapter for MinIO, R2 and AWS S3, a fault-injecting memory store, and a
  44-case conformance suite for capabilities C1 to C7.
- Sans-I/O core: writer, reader and topic catalog as pure state machines, run by a scripted
  driver in tests and a real runtime in production.
- Single writer per group: batching, pipelined commits, idempotent producers, identical retries
  and read-back for every ambiguous outcome. A commit deadline answers unknown, and the slot
  is then decided by the chain alone. Each sequence commits once over 10,000 random retry
  schedules with crashes.
- Recovery: a group's state is rebuilt from its chain alone, equal to the reference model
  after a crash at any point. Every halt raises an alert with the evidence.
- Reader: head discovery from the chain alone, hash-checked ranged reads, cached and fresh
  modes, long poll, and read-your-acks on the same agent.
- Agent: a Connect API (Connect, gRPC, gRPC-Web, JSON) in single-agent mode. It recovers every
  group from the bucket after a kill -9. `pipberry debug recover` shows what a cold start
  rebuilds and what it costs.
- CLI, and a Go SDK with batching, futures, same-sequence retries and owner routing, checked
  against shared conformance vectors.

## Develop

Requires Go 1.27+, [golangci-lint](https://golangci-lint.run) v2 and [Buf](https://buf.build).
Docker is needed only for MinIO.

```sh
make check        # gofmt, vet, lint, pipberrylint, buf, tidy, race tests
make test-int     # storage, end to end, API, SDK and CLI suites on MinIO in Docker
make acceptance   # append, read, kill -9, restart, read through the CLI on MinIO
make fuzz         # every fuzz target, 1m each
```

## Docs

[API](docs/api.md) · [CLI](docs/cli.md) · [Go SDK](docs/sdk.md) ·
[Correctness contract](docs/correctness.md) · [Commit protocol](docs/protocols/commit.md) ·
[Read protocol](docs/protocols/read.md) · [Recovery](docs/protocols/recovery.md) ·
[Core and runtime](docs/core.md) ·
[Formats](docs/formats.md) · [Storage](docs/storage.md) · [Decisions](docs/adr) ·
[Changelog](CHANGELOG.md)

## License

MIT
