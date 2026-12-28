# pipberry

A simulation-first, object-storage-native distributed log.

Records and authoritative metadata both live in object storage. Each commit group is a chain
of numbered objects, and generation `g+1` is created exactly once with `If-None-Match: *`.
That single primitive gives ordering, fencing and crash recovery without a separate metadata
service.

> Status: experimental, pre-alpha. Nothing here is production ready.

## Install

```sh
brew install jackeddisciple/tap/pipberry
```

Or take a signed archive, the image or `go install`: [install](docs/install.md).

## Quickstart

```sh
pipberry dev &                                   # one agent on :9090, in memory
pipberry topic create orders --partitions 4
seq 12 | sed 's/.*/{"key": "order-&", "value": {"qty": &}}/' | pipberry produce orders
pipberry consume orders --partition 0 --group billing   # run it again: it resumes
pipberry partition describe orders 0
pipberry sim run --scenario delayed-apply --seed 42 --dump ./snap   # a simulated cluster
pipberry debug chain orders.g0 --dir ./snap
pipberry verify ./snap --deep                    # audit it from storage alone
```

`pipberry dev --minio` runs the same agent on local MinIO (`make minio-up`). From Go:

```go
client, _ := pipberry.Dial(ctx, "http://localhost:9090")
p := client.Producer("orders", pipberry.ProducerOptions{})
offset, err := p.Send(ctx, pipberry.Record{Key: []byte("order-42"), Value: body}).Wait(ctx)
```

## What works

**The log**
- One writer per commit group with pipelined commits and idempotent producers. A reply that never
  came is settled by the chain, with an identical retry or a read-back, never by a guess.
- Commit groups of one partition or many, small batches inside the commit record, and one segment
  for all groups of an agent: three knobs that cut requests and change no guarantee.
- Failover without a coordinator. Agents watch each other's heartbeats in the bucket, the groups of
  a dead one are served again after about 10 s, and one that stops hands them over first. Heartbeats only
  suggest an owner: every move is an epoch change in the chain, and a stale owner is fenced.
- Recovery from the newest checkpoint and at most 1,000 records, however long the log is.
- Readers that find the head from the chain alone, a shared block cache, long poll, fresh mode.
- Consumer groups, retention by age and size, garbage collection with keys of its own, and pruning
  of old commit records.
- A Connect API (Connect, gRPC, gRPC-Web, JSON), a CLI and a Go SDK.

**What it costs**
- `pipberry bench cost` prices a workload on S3 and R2, next to Kafka if you like. `/metrics` has the
  running bill, and a monthly ledger keeps paid stores inside their free tier.
- `pipberry bench run` measures latency, throughput, takeover and recovery under open loop load and
  counts every request ([results](docs/evidence/benchmarks.md)).

Measured on one Apple M1 laptop that runs the load, the agents and MinIO together
([all results](docs/evidence/benchmarks.md), [how](docs/benchmarks.md)):

| | |
|---|---|
| Append of 1 KiB at the defaults, a flush every 250 ms | p50 139 ms, p99 262 ms |
| The same with a flush every 50 ms | p50 33 ms, p99 58 ms |
| The most one agent takes | 339 MiB/s, with 2 cores and 764 MiB of memory |
| No commits after an agent died, at a lease of 10 s | 10.7 s, at most 11.6 s |
| From process start to first commit, on a log of 1,000,000 | 463 ms, p99 496 ms |
| Requests sent, against the cost model | within 1% at 1,000 appends a second, 3% at 50 to 200 MiB/s |
| Appends that failed through 57 crashes | 0 of 1,134,624 |
| An append on Cloudflare R2, over a home connection | p50 1.8 s, p99 3.7 s |

**Running it**
- Metrics, OpenTelemetry traces and JSON logs, where one attempt ID leads from a client's error to the
  store requests behind it. A Grafana dashboard, fourteen tested alerts and
  [runbooks](docs/operations/README.md).
- TLS, tokens with scopes, and credentials for each role: an agent cannot delete and a verifier cannot
  write, and the store itself sees to it where it can ([security](docs/operations/security.md)).

**How it is tested**
- Simulation: a whole cluster under virtual time with the real state machines, replayed exactly from
  one seed. Fifteen scenarios of store, network, process and clock faults, sixteen invariants, and
  every client history checked for linearizability.
- A verifier that shares no code with the engine audits a bucket, even a live one. It names all 71
  kinds of damage it is tested with ([matrix](docs/evidence/detection-matrix.md)).
- A bug zoo: 28 protocol mistakes planted on purpose, each caught within a median of 10 seeds or
  fewer ([results](docs/evidence/bug-zoo.md)). A failing run becomes a bundle that replays anywhere
  and shrinks to about a hundred events.
- A soak: three agents under load for 24 hours while something broke every five minutes, 287 times
  in all. None of 7.9 million appends failed, and nothing was lost, doubled or changed
  ([report](docs/evidence/b15-soak.md)).
- A provider lab of sixteen suites, from create races to chaos. MinIO and Cloudflare R2 are supported
  on that evidence, AWS S3 is not tested yet ([matrix](docs/evidence/providers.md)).

## Find a bug

```sh
pipberry sim run --scenario SC-11 --seed 53 --plant gc-skips-slot-check   # fails, writes a bundle
pipberry sim minimize sim-out/bundles/sc11-0x35-a5bc32a7eaf5              # 5,988 events to 59
pipberry sim inspect --html sim-out/bundles/sc11-0x35-f30ce8d8707b > bug.html
pipberry sim diff sim-out/bundles/sc11-0x35-f30ce8d8707b                  # after a fix: what changed
```

## Develop

Requires Go 1.27.5+, [golangci-lint](https://golangci-lint.run) v2 and [Buf](https://buf.build).
Docker is needed only for MinIO.

```sh
make build        # both programs into bin/
make check        # gofmt, vet, lint, pipberrylint, buf, tidy, race tests
make test-int     # storage, end to end, API, SDK and CLI suites on MinIO in Docker
make acceptance   # append, read, kill -9, restart, read through the CLI on MinIO
make evidence     # regenerate docs/evidence from the tests
make fuzz         # every fuzz target, 1m each
make sim-smoke    # a 2,000 seed campaign across every scenario
make lab          # every provider suite on MinIO, four nodes that lose their quorum included
make sim-real     # the simulator and MinIO side by side
make bench        # measure bench/plans on MinIO, then make bench-report
make soak         # a day of load and trouble on MinIO, then make soak-report
make observe-up   # Prometheus, Grafana and Jaeger for the agents on this machine
make corpus       # replay every failure bundle in testdata/corpus
make verify-fixtures  # damage buckets in 71 ways, the verifier must name each
make zoo          # how fast each planted bug is caught, into docs/evidence
```

## Docs

[Install](docs/install.md) · [API](docs/api.md) · [CLI](docs/cli.md) · [Go SDK](docs/sdk.md) ·
[Correctness contract](docs/correctness.md) · [Commit protocol](docs/protocols/commit.md) ·
[Read protocol](docs/protocols/read.md) · [Recovery](docs/protocols/recovery.md) ·
[Liveness](docs/protocols/liveness.md) · [Consumer offsets](docs/protocols/offsets.md) ·
[Retention and GC](docs/protocols/retention.md) ·
[Core and runtime](docs/core.md) · [Simulation](docs/simulation.md) ·
[Verifier](docs/verifier.md) ·
[Formats](docs/formats.md) · [Storage](docs/storage.md) ·
[Provider lab](docs/provider-lab.md) · [Cost](docs/cost.md) · [Benchmarks](docs/benchmarks.md) ·
[Operations](docs/operations/README.md) · [Security](docs/operations/security.md) ·
[Decisions](docs/adr) · [Changelog](CHANGELOG.md)

## License

MIT
