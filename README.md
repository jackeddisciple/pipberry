<p align="center">
  <a href="https://jackeddisciple.github.io/pipberry/">
    <picture>
      <source media="(prefers-color-scheme: dark)" srcset="assets/pipberry-logo-files/pipberry-logo-on-dark.svg">
      <img src="assets/pipberry-logo-files/pipberry-logo-colour.svg" alt="pipberry" height="80">
    </picture>
  </a>
</p>

<p align="center">
  A distributed log that lives in object storage.<br>
  <a href="https://jackeddisciple.github.io/pipberry/">Site</a> ·
  <a href="docs/install.md">Install</a> ·
  <a href="https://jackeddisciple.github.io/pipberry/#demo">Two minute demo</a> ·
  <a href="docs/correctness.md">Contract</a> ·
  <a href="docs/limitations.md">Limits</a> ·
  <a href="https://jackeddisciple.github.io/pipberry/releases/">Releases</a> ·
  <a href="CHANGELOG.md">Changelog</a>
</p>

Records, their order and who may write them are all kept in one bucket. Each commit group is a chain of
numbered objects, and generation `g+1` is created exactly once with `If-None-Match: *`. That one request
gives ordering, fencing and crash recovery, without disks to replicate or a metadata service to run.

> **Experimental.** Commands, settings and the API can change until 1.0.0. Read the
> [known limits](docs/limitations.md) before you trust it with anything.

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

From TypeScript, in Node, Bun, Deno, a Worker or a browser, after `npm install @pipberry/client`:

```ts
import { createClient } from "@pipberry/client";

const client = createClient({ baseUrl: "http://localhost:9090" });
const { partition, offset } = await client.producer("orders").send({ key: "order-42", value: body });
for await (const r of client.consumer("orders", { partition, from: offset })) await handle(r.offset, r.value);
```

## What it does

- **Commits that settle.** One writer per group, idempotent producers, and a reply that never came is
  looked up in the chain, never guessed.
- **Failover without a coordinator.** The groups of a dead agent are taken over by others through the
  chain itself, and a stale owner is fenced.
- **Fast recovery** from the newest checkpoint and [at most 1,000 records](docs/protocols/recovery.md),
  however long the log is.
- **Consumer groups, retention, garbage collection** and pruning, with credentials of their own.
- **Knobs for the bill.** Shared segments, small batches inside the commit record and bigger groups cut
  requests and change no guarantee. `pipberry bench cost` [prices a workload](docs/cost.md) first.
- **Connect, gRPC, gRPC-Web and JSON** on one port, a [CLI](docs/cli.md), and SDKs for [Go](docs/sdk.md) and
  [TypeScript](docs/sdk-typescript.md) that never write a retry twice, held to the same
  [test vectors](sdk/conformance).
- **Built to be run.** Metrics, traces and logs share one ID per attempt. A dashboard, tested alerts,
  [runbooks](docs/operations/README.md) and TLS come along.
- **Made to be shared.** A [token](docs/operations/security.md#limits) can be held to some topics and to so
  much a second or a day. On that stands [a playground](docs/playground.md) that two commands start.

Measured on one Apple M1 laptop that runs the load, the agents and MinIO together
([all results](docs/evidence/benchmarks.md), [how](docs/benchmarks.md)):

| | |
|---|---|
| Append of 1 KiB at the defaults, a flush every 250 ms | p50 139 ms, p99 262 ms |
| The same with a flush every 50 ms | p50 33 ms, p99 58 ms |
| The most one agent takes | 339 MiB/s |
| No commits after an agent died, at a lease of 10 s | 10.7 s, at most 11.6 s |
| From process start to first commit, on a log of 1,000,000 | 463 ms, p99 496 ms |
| An append on Cloudflare R2, over a home connection | p50 1.8 s, p99 3.7 s |

## How it is tested

- **Simulation.** The real state machines run as a whole cluster under virtual time, replayed exactly
  from one seed. [No seed of 1,175,000](docs/evidence/campaigns.md) broke an invariant before 0.2.0.
- **Planted bugs.** 28 protocol mistakes were put in on purpose, and each is caught within a median of
  [10 seeds or fewer](docs/evidence/bug-zoo.md). A failing run becomes a bundle that replays anywhere,
  shrinks to what can be read and opens as [a page to step through](docs/simulation.md#from-a-failure-to-its-cause).
- **[Real bugs](docs/evidence/found-bugs.md).** Six that nobody planted, each with the run that showed it.
- **A verifier** that shares no code with the engine audits a bucket, even a live one, and names all
  [71 kinds of damage](docs/evidence/detection-matrix.md) it is tested with.
- **A soak.** Three agents under load for 24 hours, with something broken every five minutes.
  [None of 7.9 million appends](docs/evidence/b15-soak.md) failed, and nothing was lost, doubled or changed.
- **A provider lab** of sixteen suites. [MinIO and Cloudflare R2](docs/evidence/providers.md) are supported
  on that evidence. AWS S3 has not been tested.

[A table](docs/evidence/traceability.md) leads from every guarantee to what checks it.

## Find a bug

```sh
pipberry sim run --scenario SC-11 --seed 53 --plant gc-skips-slot-check   # fails, writes a bundle
pipberry sim minimize sim-out/bundles/sc11-0x35-a5bc32a7eaf5              # 5,988 events to 59
small=sim-out/bundles/sc11-0x35-f30ce8d8707b
pipberry sim inspect --html $small > bug.html                             # step through it
pipberry sim diff --html --without-plant $small > both.html               # beside a run without the bug
```

## Check it yourself

Go 1.27.5 and Docker are enough. The first two commands build it and replay a kept failure to the very
event, the third measures the first row of the table above for half a minute:

```sh
git clone https://github.com/jackeddisciple/pipberry && cd pipberry && make build
bin/pipberry sim replay --bundle testdata/zoo/gc-skips-slot-check --allow-build-mismatch
make bench-quick
```

`make corpus` replays every failure that is kept, `make bench` measures all of it, and `make help` lists
the rest.

## Contributing

[CONTRIBUTING.md](CONTRIBUTING.md) has what you need to change something, and to
[try another store](CONTRIBUTING.md#another-store). Vulnerabilities go [in private](SECURITY.md).

## License

[MIT](LICENSE)
