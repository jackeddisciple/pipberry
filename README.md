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
- Ownership: agents share a bucket, and every move of a group is fenced by an epoch change in
  its chain. A stale owner always steps down, and no two agents commit at one epoch.
- Failover: agents watch each other's heartbeats in the bucket. A dead agent's groups are taken
  over in 10 to 15 s, groups spread over the agents that are up, and one that stops hands its
  groups over first. Heartbeats only suggest an owner, the chain decides.
- Consumer groups: offsets are chains too, served by any agent. A group resumes where it
  committed, and two members on one partition find out.
- Reader: starts at a checkpoint, finds the head from the chain alone, hash-checked ranged reads,
  cached and fresh modes, long poll, and read-your-acks on the same agent.
- Retention by age and size, enforced by each group's owner. `pipberry gc run` collects what was
  trimmed or orphaned: a segment goes only when no commit can ever name it, however late a request
  lands. The collector has keys of its own and cannot write; agents cannot delete.
- Pruning, off by default: old commit records can go too. A few always stay, so whoever slept through
  it finds out, without any clock.
- Agent: a Connect API (Connect, gRPC, gRPC-Web, JSON). It recovers every group from the bucket
  after a kill -9, writes checkpoints and the hint in the background, and stays inside a
  per-run request budget. A group whose store calls hang does not slow the others down.
- Provider lab: `pipberry provider test` runs sixteen suites on a bucket, from create races to the
  whole log under chaos, with a hard cap on requests and spend. MinIO and Cloudflare R2 are supported
  on that evidence, AWS S3 is not tested yet ([matrix](docs/evidence/providers.md)).
- Simulation: a whole cluster under virtual time with the real machines, replayed exactly from
  one seed. Fifteen YAML scenarios cover store, network, process and clock faults, split
  brain, paused owners, GC, pruned logs, consumer groups, topic changes and a swarm of everything.
- Checking: sixteen invariants checked as a run goes, and each client history checked for
  linearizability with Porcupine.
- Verifier: a separate program that shares no code with the engine audits a bucket or a snapshot,
  even while agents write to it. It has 22 checks and names all 65 kinds of damage it is tested
  with ([matrix](docs/evidence/detection-matrix.md)). It can only read, counts every request and
  never touches a paid endpoint unasked.
- A bug zoo: twelve classic protocol mistakes and fourteen more, planted on purpose. Each is
  caught within a median of 14 seeds or fewer ([results](docs/evidence/bug-zoo.md)).
- Failures you can read: a failing run becomes a bundle that replays anywhere, shrinks to a few
  dozen events and opens as a timeline.
- Evidence: every fault at a store boundary has a test, listed in the
  [boundary matrix](docs/evidence/boundary-matrix.md).
- CLI, and a Go SDK with batching, futures, same-sequence retries, agent discovery and consumer
  groups, checked against shared conformance vectors.

## Find a bug

```sh
pipberry sim run --scenario SC-11 --seed 53 --plant gc-skips-slot-check   # fails, writes a bundle
pipberry sim minimize sim-out/bundles/sc11-0x35-b13b7c8c132a              # 4,894 events to 59
pipberry sim inspect --html sim-out/bundles/sc11-0x35-dcd4312858ca > bug.html
pipberry sim diff sim-out/bundles/sc11-0x35-dcd4312858ca                  # after a fix: what changed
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
make lab          # every provider suite on MinIO, four nodes that lose their quorum included
make sim-real     # the simulator and MinIO side by side
make corpus       # replay every failure bundle in testdata/corpus
make verify-fixtures  # damage buckets in 65 ways, the verifier must name each
make zoo          # how fast each planted bug is caught, into docs/evidence
```

## Docs

[API](docs/api.md) · [CLI](docs/cli.md) · [Go SDK](docs/sdk.md) ·
[Correctness contract](docs/correctness.md) · [Commit protocol](docs/protocols/commit.md) ·
[Read protocol](docs/protocols/read.md) · [Recovery](docs/protocols/recovery.md) ·
[Liveness](docs/protocols/liveness.md) · [Consumer offsets](docs/protocols/offsets.md) ·
[Retention and GC](docs/protocols/retention.md) ·
[Core and runtime](docs/core.md) · [Simulation](docs/simulation.md) ·
[Verifier](docs/verifier.md) ·
[Formats](docs/formats.md) · [Storage](docs/storage.md) ·
[Provider lab](docs/provider-lab.md) · [Cost](docs/cost.md) · [Decisions](docs/adr) ·
[Changelog](CHANGELOG.md)

## License

MIT
