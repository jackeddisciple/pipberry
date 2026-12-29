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
pipberry sim campaign --scenario all --seeds 2000 --verify 2       # audits every other bucket
pipberry sim replay --bundle ./b/sc11-0x35-340af9861e16            # by seed or decisions
pipberry sim minimize ./b/sc11-0x35-340af9861e16                   # shrink it
pipberry sim inspect ./b/sc11-0x35-dcd4312858ca                    # read it as a timeline
make sim-smoke | sim-campaign SHARD=1/4 | sim-nightly | sim-double | sim-bench | corpus
```

## Pieces

| Piece | What it does |
|---|---|
| Entropy | A tree of splitmix64 streams named off the seed (`store/latency`, `net/<node>`, `faults/split`, `buggify/<node>`, ...). Adding a stream never shifts another. Probabilities are integer parts per million, so runs agree across architectures. |
| Decisions | Every draw that changes a run (a fault firing, a chosen delay, a chaos action) is keyed by stream, site and call number. A run can be driven from a decision log instead of the seed. |
| Scheduler | Events ordered by virtual time, then a seeded tie break, then insertion. A run stops when done, or fails INV-15 at 50,000 events (twice that with liveness) or 10 virtual minutes. |
| Trace | One JSON line per step, each event of one [documented shape](formats.md#simulation-traces); the trace hash is the SHA-256 of those lines. `--trace` prints them as text. |
| Clocks | Each node has a monotonic clock with drift (up to ±10%) and a wall clock that can be skewed and jump. Timers fire on the node's clock and never early. |
| Store | The memory store's semantics behind a scheduled component: latency per operation and size, a caller timeout, requests that keep going after their caller gave up, and deletes for the GC. |
| Network | FIFO links with delay, drops, duplicates and reorders; partitions and half-open links. |
| Processes | One event at a time, so a machine is never re-entered. Crash, restart with recovery, pause, slow node, and the production request budget. |
| Agents | The server agent's glue, including the topic catalog and [liveness](protocols/liveness.md): topics resolve as the server resolves them, a new partition's group opens on first use, and agents replace each other as they do in production. |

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

Sections: `cluster` (agents, topics, `cg_size`, `retention`, `prune` with its `stride`), `workload` (producers with rate changes, consumers, consumer `groups`,
an `admin`), `store` (`profile`, `allow_unsafe`, `faults` rules, `windows` at random or `at` a
fixed time, `throttle`, `budget`, `measured`), `network`, `buggify`, `chaos` (`disrupt`, `split_brain`, `pause`, `clocks`, `slow`, `deaths`), `operator`
(`rolling` restarts, `joins`, `leaves`, `gc`, `trim`), `writer` overrides, `liveness` and `plant`. Anything with
`on: <pct>` is switched on for that share of seeds.

## Measured latency

By default the store is slower and more uneven than most real ones, because that finds more bugs.
`--latency minio` or `--latency cloudflare-r2` on `sim run` and `sim campaign` gives it the quantiles the
[provider lab](provider-lab.md) measured, from `profiles/calibration/`, or from a file of your own.
One draw covers a request both ways, spikes still multiply it, and a throttling rate the lab found
applies wherever a scenario sets none of its own.

The numbers are copied into the scenario as `store.measured` and draw nothing themselves, so every
other choice a seed makes stays the same, and a bundle still replays after the provider was
measured again. `make sim-real` runs SC-01 and SC-09 on the simulator and on MinIO and compares
them ([results](evidence/sim-real.md)).

## Group sizes

`--cg-size n` on `sim run` and `sim campaign` puts n partitions in every commit group, 1 to 16. A
topic keeps as many groups as the scenario gave it, and everything else that a seed draws stays.
Most scenarios have one or two partitions in a group and rarely commit two at once. At 16, up to
55% of the commits carry several, and some all of them. The size is written into the scenario as
`cluster.cg_size`, so a bundle keeps it.

## Workloads

- **Producers** retry each batch with identical bytes, follow owner hints and switch between
  steady, burst and slow sending.
- **Consumers** read cached or fresh and check every answer is contiguous.
- **Consumer groups** share a partition and commit their [offsets](protocols/offsets.md)
  through whichever agent answers, as the SDK does: the same commit again until it is settled,
  and again on top of a conflict only if the member is still ahead. They race each other, crash
  and resume from the chain. Every answer is held against the chain as it is heard (INV-14).
- **The admin** creates topics, grows them and changes retention through crashing agents,
  retrying through unknown outcomes on the revision it last saw. Every new partition gets a
  producer. Topic chains must end where the admin was told they did.
- **The operator** takes over and hands off groups, rolls restarts that hand groups off
  first, starts agents late and retires others early, and runs the GC. With liveness on, an
  agent that is told to stop decides itself who gets its groups. It also trims partitions,
  sometimes past their end, and holds each answer against the chain. A reader that asks for a
  trimmed record goes on at the log start.
- **Retention**: owners check their groups as the server does, by the scenario's age and size or
  by the newest revision of a topic the admin made. A trim that no policy and no operator asked
  for breaks INV-02, and so does an owner that keeps what its policy lets go of.
- **The GC** hosts the real [collector](protocols/retention.md), a new one for each pass, and in a
  cluster with `prune` the real pruner beside it, as two overlapping runs would. Passes
  overlap, and one in ten dies partway. INV-08 and INV-10 are checked the moment each delete lands.

## Faults and chaos

Store: lost replies, delayed apply (up to 120 s past the caller's timeout), 500s and 503s
applied or not, 409s applied or not, hangs, bit flips on reads, throttling, outage windows
that fail or hang, quorum loss, latency spikes up to 50 times, 503 bursts, and request
budgets that run out, under agents that stop accepting appends in time or, with `settle` below
100, some that do not (lifted when the world goes quiet, with the agents they stopped restarted). Network: delay, drop, duplicate, reorder. Chaos: owner crashes, takeovers and
handoffs; split brain, with clients cut to one side and an operator taking groups over on
each; owners paused right after sending a commit create; clock skew up to ±10 minutes, drift
up to ±10% and jumps; slow agents; agents that die for good, though never the last one.

A run has an active phase and a quiet one. When the world goes quiet, faults stop, links
heal, crashed agents restart, paused ones resume and buggify turns off. The run ends when
every client is done and every write has landed.

## Buggify

| Site | Effect |
|---|---|
| `writer.tiny_batches` | seal a batch after one request |
| `writer.delay_commit` | wait 1 to 200 ms between a segment upload and its commit create |
| `writer.slow_takeover` | hold an epoch change back 1 to 5,000 ms, so that its slot may be filled and pruned by then |
| `hint.fail` | drop a hint update without sending it |
| `ckpt.now` | write a checkpoint at once, even mid-takeover |
| `owner.idle_probe` | probe the slot past the head now, at most once per instant |
| `reader.rest` | forget the log right before a request, as a reader does after five quiet minutes |
| `runtime.small_mailbox` | cap a group's unanswered request bytes at 4 KiB |
| `gc.eager` | run another GC pass at once, with no grace |

## Scenarios

| ID | Name | Stresses | Invariants |
|---|---|---|---|
| SC-01 | single-writer-happy-path | one agent, no faults: every batch acked, no alert | INV-01 to INV-05 |
| SC-02 | concurrent-producers | many producers per partition sharing commit groups | INV-02, INV-06 |
| SC-03 | ambiguous-commit | lost replies, errors, 409s and hangs on commit creates | INV-01, INV-06 |
| SC-04 | delayed-apply | creates landing long after timeouts, across crashes and takeovers | INV-07, INV-10 |
| SC-05 | takeover-storm | 5 agents crashing every few seconds, up to 4 for good, replaced by the rest while an operator races them | INV-07, INV-11, INV-13, INV-15 |
| SC-06 | split-brain | 5 agents cut in two with an operator taking over on each side | INV-07, INV-13 |
| SC-07 | paused-owner | 5 agents, an owner frozen 5 to 60 s right after sending a commit create and replaced meanwhile | INV-07 |
| SC-08 | clock-chaos | skew up to ±10 min, drift up to ±10%, wall jumps | all safety |
| SC-09 | slow-and-throttled-store | latency spikes, 503 bursts, slow agents | INV-15 |
| SC-10 | store-outage | the store failing or hanging up to a minute, budgets running out | INV-01, INV-15 |
| SC-11 | retention-and-gc | retention by age and size, trims and GC racing commits and delayed creates | INV-02, INV-09, INV-10 |
| SC-12 | checkpoint-churn | checkpoints every few commits, some read back corrupt | INV-11, INV-12 |
| SC-13 | consumer-offsets | group members racing offset commits, crashing and resuming | INV-14 |
| SC-14 | swarm | a random subset of every fault, chaos and buggify site | all |
| SC-15 | pruned-chains | logs [pruned](protocols/retention.md#pruning) close behind their checkpoints while owners freeze, creates land late in pruned slots and checkpoints read back corrupt | INV-01, INV-08, INV-10 to INV-13 |

Each scenario is checked to do what its file says: over a few seeds its faults, chaos and
workloads show up in the traces.

## Checks

Each invariant is checked at the event that could break it, so a violation names the moment it
happened ([ADR-032](adr/032-judging-runs-from-both-sides.md)). Every one has a bug planted
against it that a test requires it to catch.

| ID | What must hold | Checked when | Planted bug |
|---|---|---|---|
| INV-01 | An acknowledged record is in the log at its offset | a client is told | `ack-on-timeout` |
| INV-02 | Offsets are contiguous and never reused | a record lands, a trim is answered | `offsets-at-seal`, `reuses-offsets`, `trims-past-end` |
| INV-03 | Appends and fresh reads of a partition are linearizable | the history is complete | `skips-head-probe` |
| INV-04 | A read returns only what is committed there | a fetch is answered, and from the history | `cache-by-offset`, `reads-from-listing` |
| INV-05 | A read is contiguous, in order, from where it asked | a fetch is answered | `partial-fetch` |
| INV-06 | No producer sequence is committed twice | a record lands | `skips-dedup`, `recommits-on-timeout` |
| INV-07 | Epochs never go back, appends carry the one in effect | a record lands | `ignores-fence`, `writes-before-epoch` |
| INV-08 | Generations are contiguous, every link matches and pruning keeps what it must | a record lands, a record or checkpoint is deleted, the run ends | `link-at-seal`, `prunes-takeovers` |
| INV-09 | A referenced block exists and matches its hash and count | a record lands | `commit-before-upload` |
| INV-10 | No segment is deleted while a record may name it, no record while it holds live data inline | a delete lands | `gc-skips-slot-check`, `collects-for-one`, `prunes-inline` |
| INV-11 | A recovered writer equals the reference model and is no older than when it began | recovery ends | `recovery-skips-producers`, `trusts-missing` |
| INV-12 | A checkpoint equals replay up to it | a checkpoint lands | `checkpoint-skips-producers`, `trusts-slot` |
| INV-13 | No two agents commit at one epoch | a record lands | `serves-unclaimed`, `epoch-from-memory` |
| INV-14 | Offset chains are contiguous, never go back or past the log, and members are told the truth about them | an offset commit lands, a member gets an answer | `offsets-past-log` |
| INV-15 | Once faults stop, every group finds an owner unasked, takes a write and every request is answered | the quiet period | `forgets-retry`, `skips-failover` |
| INV-16 | Nothing is acknowledged on a store that breaks C1 or C2 | a client is told | `admits-any-store` |

When the quiet begins, agents with liveness get ten lease timeouts to find an owner for every
group they know of or gave up. Then a probe writes one batch to every group, so a group left
without an owner shows up. At the end the store's contents must still be what landed, topic
chains must match the admin (TOPIC), and no alert may be unexpected (ALERT).

**Histories.** Each client's calls and answers are recorded with when it asked and heard. An
answer that one other answer contradicts, or that shows a record nobody had sent, is found
straight away. For the rest, Porcupine checks every partition on its own for a legal order:
appends in real time order, fresh reads that show all that was acknowledged before them, and
calls that never returned taking effect later or never. Cached reads must be a prefix of the
log, and how stale they were is reported. A check that runs out of its budget (2,000 operations, 10 s) is inconclusive, which
fails the command: it is not a pass.

**Planted bugs.** `--plant <name>` turns one on. `gc-skips-slot-check`, `offsets-past-log`,
`admits-any-store` and `skips-failover` are in every build; the others are in the core and need
`go build -tags planted`. Release builds hold none of them.

**The bug zoo.** Twelve of them, BZ-01 to BZ-12, are the mistakes a protocol like this invites:
acknowledging a timeout, committing again after one, reusing offsets, deleting by age and so on.
`pipberry sim zoo` runs each in its scenario until it has been caught 25 times, takes the median
number of seeds between finds and minimizes the first. `make zoo` does that for every planted bug,
writes [evidence/bug-zoo.md](evidence/bug-zoo.md) and keeps the counterexamples in `testdata/zoo`.
`make test-planted` runs a short one and replays those.

**Unsafe stores.** A store profile that breaks C1 or C2 is refused, in a run as by `server start`,
unless the scenario sets `allow_unsafe`.

## Campaigns

`pipberry sim campaign` spreads seeds round robin over the scenarios on every core.
`--shard i/n` runs every n-th seed, so n machines cover a campaign between them. The report
records the build, the machine, throughput, how many seeds had each fault on and how often it struck,
the fault mixes that failed and a digest over every run's trace hash: equal digests mean equal
campaigns, whatever the parallelism.

| Campaign | Seeds | When |
|---|---|---|
| `make sim-smoke` | 2,000 across all scenarios, half of them audited | every pull request |
| `make sim-campaign SHARD=i/4` | 1,000 per scenario, four shards, a tenth audited | every pull request |
| `make sim-groups CG_SIZES=n` | 4,500 across all scenarios with 1, 4 and 16 partitions in every group, a fifth audited | every pull request |
| `make corpus` | every bundle in `testdata/corpus` | every pull request |
| `make sim-nightly` | 100,000 swarm seeds, others every day, four shards, one in 19 audited so that each shard gets its share, failures minimized | nightly |
| the same with `SIM_ARGS='--cg-size n'` | 25,000 swarm seeds at 1, 4 and 16 partitions in a group | nightly |
| the same with `SCENARIO=all` | 10,000 seeds over all scenarios | nightly |
| `make sim-double` | 1,000 seeds twice, GOMAXPROCS 1 and more, one process and two | nightly |
| release | 1,000,000 swarm seeds and 100,000 over all scenarios (`seeds` input of the nightly workflow) | before a release |

What ran before each release is in [evidence/campaigns.md](evidence/campaigns.md). `make campaign-evidence
RUN=<run> FOR=<version>` fetches the reports of a nightly run and adds them.

`--verify n` hands the bucket that every n-th seed of each scenario leaves behind to
[`pipberry-verify`](verifier.md) for a deep audit. It shares no code with the engine, so it also
sees mistakes that the invariants, which use the engine's own formats, cannot. A finding fails the
campaign. Replays run without the verifier, so what only it finds comes with the two commands that
show it again and not with a bundle.

## Bundles and replay

Every failing seed of `sim run` or `sim campaign` becomes a [bundle](formats.md#failure-bundles)
under `sim-out/bundles`: the scenario file, the decision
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

## From a failure to its cause

`sim minimize` shrinks a bundle ([ADR-034](adr/034-minimizing-failures.md)). It reruns the
failure up to 2,000 times with something taken away: faults, whole sections of the scenario,
agents, clients and records, the length of delays and outages, everything after the violation.
A change stays if the same invariant still breaks, no later than before. The small run is a
bundle like any other, with a scenario of fixed values.

`sim inspect` draws a bundle as a timeline, a lane for each agent, client and the store. Reads
of the store, messages and machine steps are hidden unless `--all`; `--lane`, `--from` and
`--until` narrow it. `--html` writes a page that needs nothing else and starts at the violation:
what led to it is lit, and each step of that can be followed back
([ADR-028](adr/028-one-page-to-look-at-a-run.md)). `sim diff` lines two runs up and shows where they
part, ignoring times and random IDs. Given one bundle, it compares the recorded run with a replay by
this build. `--without-plant` replays it without its planted bug, which shows what a correct agent
does with the same faults.

```sh
pipberry sim minimize sim-out/bundles/<dir>            # writes a small bundle beside it
pipberry sim inspect --html sim-out/bundles/<small> > bug.html
pipberry sim diff sim-out/bundles/<small>              # after a fix: what it changed
pipberry sim diff --without-plant --html sim-out/bundles/<small> > both.html
```

The GC bug planted in the corpus goes from 4,894 events, 13 faults and 12 nodes to 59, 1 and 2.
A segment is deleted while the delayed commit that names it is still on its way:

```
             agent-a
             │ store
             │ │ gc
             │ │ │ check
    0.113483 │ ■ │ │  store    agent-a put orders.g0 record 1: ok, genesis at epoch 1
    0.121103 ▲ │ │ │  agent-a  opens orders.g0: serving at record 1, epoch 1
    0.136910 │ □ │ │  store    agent-a put segment agent-a-1…EV7C8K: ok
    0.167016 │ ! │ │  store    delayed_apply hits agent-a's put orders.g0 record 2
    0.564537 │ │ □ │  gc       deletes segment agent-a-1…EV7C8K
    0.586595 │ │ │ ✗  check    INV-10 …deleted while its intent (orders.g0, 2) was open
```

Fix the bug with a unit test that fails first, then copy the bundle into the corpus with
`"expect": "clean"` and a note, and give it a row among the [bugs found](evidence/found-bugs.md).

## Determinism

`internal/sim` follows the core's rules, and pipberrylint enforces them: no wall clock, no
global randomness, no goroutines, channels, select, sync, os, net or syscall, and no map
ranged over unless its keys are sorted or the loop is marked `//pipberry:orderless` with a
reason. go-cmp is out too: it words the same difference in another way in the next process, on
purpose, and what a check says is part of the trace. Campaigns run seeds on parallel workers, one
world each. `make sim-double` runs the same seeds twice under different GOMAXPROCS in one process
and in two, and `testdata/sim/hashes.txt` holds 100 trace hashes that must match on every machine;
CI checks them on Linux, and `make golden` rewrites them when a change means to alter traces.

Throughput (B-12) is in [evidence/b12-simulator.md](evidence/b12-simulator.md).
