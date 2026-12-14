# Simulation

`internal/sim` runs a whole Pipberry cluster on one goroutine under virtual time: agents
hosting the real writer, reader and topic catalog machines, producers, consumers and
consumer groups, an admin, an operator with a garbage collector, a store, a network and
per-node clocks. Every choice comes from one 64-bit seed, so a seed names a run and replays
it exactly. The machines are the production ones, unchanged; only the drivers around them
are simulated ([ADR-030](adr/030-simulation-hosts-real-machines.md)).

```sh
pipberry sim scenarios
pipberry sim run --scenario takeover-storm --seed 7                # summary and trace hash
pipberry sim run --scenario SC-04 --seed 7 --trace --dump ./snap
pipberry sim run --file my-scenario.yaml --seed 3                  # your own scenario
pipberry sim campaign --scenario all --seeds 2000 --bundles ./b    # bundles every failure
pipberry sim replay --bundle ./b/sc11-0x35-b5cfd4126e66            # by seed or decisions
make sim-smoke | sim-campaign SHARD=1/4 | sim-nightly | sim-double | sim-bench | corpus
```

## Pieces

| Piece | What it does |
|---|---|
| Entropy | A tree of splitmix64 streams named off the seed (`store/latency`, `net/<node>`, `faults/split`, `buggify/<node>`, ...). Adding a stream never shifts another. Probabilities are integer parts per million, so runs agree across architectures. |
| Decisions | Every draw that changes a run (a fault firing, a chosen delay, a chaos action) is keyed by stream, site and call number. A run can be driven from a decision log instead of the seed. |
| Scheduler | Events ordered by virtual time, then a seeded tie break, then insertion. A run stops when done, or fails INV-15 at 50,000 events or 10 virtual minutes. |
| Trace | One JSON line per step; the trace hash is the SHA-256 of those lines. `--trace` prints them as text. |
| Clocks | Each node has a monotonic clock with drift (up to ±10%) and a wall clock that can be skewed and jump. Timers fire on the node's clock and never early. |
| Store | The memory store's semantics behind a scheduled component: latency per operation and size, a caller timeout, requests that keep going after their caller gave up, and deletes for the GC. |
| Network | FIFO links with delay, drops, duplicates and reorders; partitions and half-open links. |
| Processes | One event at a time, so a machine is never re-entered. Crash, restart with recovery, pause, slow node, and the production request budget. |
| Agents | The server agent's glue, including the topic catalog: topics resolve as the server resolves them, and a new partition's group opens on first use. |

## Scenarios are YAML

Each scenario is one file in `scenarios/`, embedded in the binary. Every value can be fixed or
a `[low, high]` range drawn per seed, each section from its own stream, so turning a fault on
leaves the workload as it was. Parsing is strict: an unknown key, a bad range or an unknown
fault kind is an error.

```yaml
id: SC-07
name: paused-owner
about: an owner frozen right after sending a commit create, often taken over meanwhile
invariants: [INV-07]
cluster:
  agents: [2, 3]
  topics:
    - {name: orders, partitions: [1, 4], cg_size: [1, 2]}
workload:
  producers: [2, 8]
  consumers: [1, 3]
  batches: {min: 5, max: [5, 25]}
  think: [0s, 50ms]
active: [20s, 40s]
chaos:
  pause: {every: [3s, 10s], for: [5s, 60s], takeover: 70}
```

Sections: `cluster`, `workload` (producers with rate changes, consumers, consumer `groups`,
an `admin`), `store` (`profile`, `faults` rules, `windows`, `throttle`, `budget`), `network`,
`buggify`, `chaos` (`disrupt`, `split_brain`, `pause`, `clocks`, `slow`), `operator`
(`rolling` restarts, `joins`, `leaves`, `gc`), `writer` overrides and `plant`. Anything with
`on: <pct>` is switched on for that share of seeds.

## Workloads

- **Producers** retry each batch with identical bytes, follow owner hints and switch between
  steady, burst and slow sending.
- **Consumers** read cached or fresh and check every answer is contiguous.
- **Consumer groups** share a partition, commit offsets by create-if-absent on their own
  chain, race each other, crash and resume from the chain (INV-14).
- **The admin** creates topics, grows them and changes retention through crashing agents,
  retrying through unknown outcomes on the revision it last saw. Every new partition gets a
  producer. Topic chains must end where the admin was told they did.
- **The operator** takes over and hands off groups, rolls restarts that hand groups off
  first, starts agents late and retires others early, and runs the GC.
- **The GC** deletes a segment only once every slot its intents name is filled and no record
  in those slots references it. INV-10 is checked the moment each delete lands.

## Faults and chaos

Store: lost replies, delayed apply (up to 120 s past the caller's timeout), 500s and 503s
applied or not, 409s applied or not, hangs, bit flips on reads, throttling, outage windows
that fail or hang, quorum loss, latency spikes up to 50 times, 503 bursts, and request
budgets that run out (lifted when the world goes quiet, with the agents they stopped
restarted). Network: delay, drop, duplicate, reorder. Chaos: owner crashes, takeovers and
handoffs; split brain, with clients cut to one side and an operator taking groups over on
each; owners paused right after sending a commit create; clock skew up to ±10 minutes, drift
up to ±10% and jumps; slow agents.

A run has an active phase and a quiet one. When the world goes quiet, faults stop, links
heal, crashed agents restart, paused ones resume and buggify turns off. The run ends when
every client is done and every write has landed.

## Buggify

| Site | Effect |
|---|---|
| `writer.tiny_batches` | seal a batch after one request |
| `writer.delay_commit` | wait 1 to 200 ms between a segment upload and its commit create |
| `hint.fail` | drop a hint update without sending it |
| `ckpt.now` | write a checkpoint at once, even mid-takeover |
| `owner.idle_probe` | probe the slot past the head now, at most once per instant |
| `runtime.small_mailbox` | cap a group's unanswered request bytes at 4 KiB |
| `gc.eager` | run another GC pass at once, with no grace |

## Scenarios

| ID | Name | Stresses | Invariants |
|---|---|---|---|
| SC-01 | single-writer-happy-path | one agent, no faults: every batch acked, no alert | INV-01 to INV-05 |
| SC-02 | concurrent-producers | many producers per partition sharing commit groups | INV-02, INV-06 |
| SC-03 | ambiguous-commit | lost replies, errors, 409s and hangs on commit creates | INV-01, INV-06 |
| SC-04 | delayed-apply | creates landing long after timeouts, across crashes and takeovers | INV-07, INV-10 |
| SC-05 | takeover-storm | owner crashes every few seconds, takeovers and handoffs racing them | INV-07, INV-11, INV-13 |
| SC-06 | split-brain | the cluster cut in two with an operator taking over on each side | INV-07, INV-13 |
| SC-07 | paused-owner | an owner frozen 5 to 60 s right after sending a commit create | INV-07 |
| SC-08 | clock-chaos | skew up to ±10 min, drift up to ±10%, wall jumps | all safety |
| SC-09 | slow-and-throttled-store | latency spikes, 503 bursts, slow agents | INV-15 |
| SC-10 | store-outage | the store failing or hanging up to a minute, budgets running out | INV-01, INV-15 |
| SC-11 | retention-and-gc | GC racing commits and delayed creates, retention changing | INV-09, INV-10 |
| SC-12 | checkpoint-churn | checkpoints every few commits, some read back corrupt | INV-11, INV-12 |
| SC-13 | consumer-offsets | group members racing offset commits, crashing and resuming | INV-14 |
| SC-14 | swarm | a random subset of every fault, chaos and buggify site | all |

Each scenario is checked to do what its file says: over a few seeds its faults, chaos and
workloads show up in the traces.

## Checks

Online: a producer refused a fresh sequence (INV-06), a fetch that skips or repeats an offset
(INV-05), a fresh read behind what was already read (INV-04), a GC delete of a segment a live
intent or record still needs (INV-10), a batch decided more than a minute after the world
went quiet (INV-15).

At the end, over the store's final contents: every chain replays through the reference model
(INV-02, 06, 07, 08, 10); every block matches its hash and count (INV-09); every acked batch
is in the log at its acked offsets (INV-01); every record a consumer read is there (INV-04);
no two agents commit at one epoch (INV-13); live writers and checkpoints equal replay
(INV-11, INV-12); offset chains have no holes, never go back and hold every acked commit
(INV-14); topic chains match the admin (TOPIC); every group has a genesis and the run settled
(INV-15); no unexpected alert (ALERT).

## Campaigns

`pipberry sim campaign` spreads seeds round robin over the scenarios on every core.
`--shard i/n` runs every n-th seed, so n machines cover a campaign between them. The report
records the build, the machine, throughput, the fault mixes that failed and a digest over
every run's trace hash: equal digests mean equal campaigns, whatever the parallelism.

| Campaign | Seeds | When |
|---|---|---|
| `make sim-smoke` | 2,000 across all scenarios | every pull request |
| `make sim-campaign SHARD=i/4` | 1,000 per scenario, four shards | every pull request |
| `make corpus` | every bundle in `testdata/corpus` | every pull request |
| `make sim-nightly` | 100,000 swarm seeds from the date, four shards | nightly |
| `make sim-double` | 1,000 seeds twice, GOMAXPROCS 1 and more, one process and two | nightly |
| release | 1,000,000 swarm seeds (`seeds` input of the nightly workflow) | before a release |

## Bundles and replay

A failing seed becomes a [bundle](formats.md#failure-bundles): the scenario file, the decision
log and the trace, with the build that ran it and what a replay must show
([ADR-031](adr/031-failure-bundles-and-replay.md)). `sim replay` reruns it by seed (same
build only, unless `--allow-build-mismatch`) or by its decisions, and on the same build a
different trace hash is itself a failure. Bundles that move to `testdata/corpus` replay on
every pull request: planted bugs must still be caught, fixed ones must stay fixed.

```sh
pipberry sim campaign --scenario SC-11 --seeds 100 --plant gc-skips-slot-check --bundles ./b
pipberry sim replay --bundle ./b/<dir> --mode decisions --trace
pipberry sim run --scenario SC-11 --seed <seed> --dump ./snap && pipberry debug chain orders.g0 --dir ./snap
```

Fix the bug with a unit test that fails first, then copy the bundle into the corpus with
`"expect": "clean"` and a note.

## Determinism

`internal/sim` follows the core's rules, and pipberrylint enforces them: no wall clock, no
global randomness, no goroutines, channels, select, sync, os, net or syscall, and no map
ranged over unless its keys are sorted or the loop is marked `//pipberry:orderless` with a
reason. Campaigns run seeds on parallel workers, one world each. `make sim-double` runs the
same seeds twice under different GOMAXPROCS in one process and in two, and
`testdata/sim/hashes.txt` holds 100 trace hashes that must match on every machine; CI checks
them on Linux, and `make golden` rewrites them when a change means to alter traces.

Throughput (B-12) is in [evidence/b12-simulator.md](evidence/b12-simulator.md).
