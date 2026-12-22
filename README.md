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
pipberry sim run --scenario delayed-apply --seed 42 --dump ./snap   # a simulated cluster
pipberry debug chain orders.g0 --dir ./snap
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
- Recovery: a group's state is rebuilt from its newest checkpoint plus at most 1,000 records,
  equal to the reference model after a crash at any point. A bad checkpoint falls back to an
  older one or genesis. Every halt raises an alert with the evidence.
- Ownership: agents share a bucket. Ownership moves by restart, takeover or handoff, fenced by
  epoch changes in the chain, and a stale owner always steps down. No two agents commit at
  one epoch, checked under 15 kinds of store fault.
- Reader: head discovery from the chain alone, hash-checked ranged reads, cached and fresh
  modes, long poll, and read-your-acks on the same agent.
- Agent: a Connect API (Connect, gRPC, gRPC-Web, JSON) in multi-agent mode. It recovers every
  group from the bucket after a kill -9, writes checkpoints and the hint in the background,
  and stays inside a per-run request budget.
- Simulation: a whole cluster under virtual time with the real machines, replayed exactly from
  one seed. Fourteen YAML scenarios cover store, network, process and clock faults, split
  brain, paused owners, GC, consumer groups, topic changes and a swarm of everything.
- Checking: sixteen invariants checked as a run goes, and each client history checked for
  linearizability with Porcupine. A bug planted against every invariant proves it is caught.
- Failures you can read: a failing run becomes a bundle that replays anywhere, shrinks to a few
  dozen events and opens as a timeline.
- Evidence: every fault at a store boundary has a test, listed in the
  [boundary matrix](docs/evidence/boundary-matrix.md).
- CLI, and a Go SDK with batching, futures, same-sequence retries and owner routing, checked
  against shared conformance vectors.

## Find a bug

```sh
pipberry sim run --scenario SC-11 --seed 53 --plant gc-skips-slot-check   # fails, writes a bundle
pipberry sim minimize sim-out/bundles/sc11-0x35-b5cfd4126e66              # 4,552 events to 54
pipberry sim inspect --html sim-out/bundles/sc11-0x35-c3c5a78cdad2 > bug.html
pipberry sim diff sim-out/bundles/sc11-0x35-c3c5a78cdad2                  # after a fix: what changed
```

## Develop

Requires Go 1.27+, [golangci-lint](https://golangci-lint.run) v2 and [Buf](https://buf.build).
Docker is needed only for MinIO.

```sh
make check        # gofmt, vet, lint, pipberrylint, buf, tidy, race tests
make test-int     # storage, end to end, API, SDK and CLI suites on MinIO in Docker
make acceptance   # append, read, kill -9, restart, read through the CLI on MinIO
make evidence     # regenerate docs/evidence from the tests
make fuzz         # every fuzz target, 1m each
make sim-smoke    # a 2,000 seed campaign across every scenario
make corpus       # replay every failure bundle in testdata/corpus
```

## Docs

[API](docs/api.md) · [CLI](docs/cli.md) · [Go SDK](docs/sdk.md) ·
[Correctness contract](docs/correctness.md) · [Commit protocol](docs/protocols/commit.md) ·
[Read protocol](docs/protocols/read.md) · [Recovery](docs/protocols/recovery.md) ·
[Core and runtime](docs/core.md) · [Simulation](docs/simulation.md) ·
[Formats](docs/formats.md) · [Storage](docs/storage.md) · [Decisions](docs/adr) ·
[Changelog](CHANGELOG.md)

## License

MIT
