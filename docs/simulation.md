# Simulation

`internal/sim` runs a whole Pipberry cluster on one goroutine under virtual time: agents
hosting the real writer and reader machines, producers, consumers, an operator, a store, a
network and per-node clocks. Every choice comes from one 64-bit seed, so a seed names a run
and replays it exactly. The machines are the production ones, unchanged; only the drivers
around them are simulated ([ADR-030](adr/030-simulation-hosts-real-machines.md)).

```sh
pipberry sim scenarios
pipberry sim run --scenario takeover-storm --seed 7            # summary and trace hash
pipberry sim run --scenario SC-04 --seed 7 --trace --dump ./snap
pipberry sim run --scenario all --seeds 1000                   # sweep, prints failing seeds
make sim-smoke                                                 # 500 seeds per scenario, 1,000 replayed
```

## Pieces

| Piece | What it does |
|---|---|
| Entropy | A tree of splitmix64 streams named off the seed (`store/latency`, `net/<node>`, `<agent>/<inc>/<machine>`, `buggify/<node>`, ...). Adding a stream never shifts another. Decisions can be logged as (site, value). Probabilities are integer parts per million, so runs agree across architectures. |
| Scheduler | Events ordered by virtual time, then a seeded tie break, then insertion. Runs stop when done, idle, or at an event or time cap. |
| Trace | One line per step, `<ns> <lane> <kind> k=v ...`, folded into a running SHA-256: the trace hash. |
| Clocks | Each node has a monotonic clock with drift (up to ±10%) and a wall clock that can jump. Timers fire on the node's clock and never early. A reboot resets uptime. |
| Store | The memory store's semantics behind a scheduled component: latency per operation and size, a caller timeout, and requests that keep going after their caller gave up or crashed. |
| Network | FIFO links with delay, drops, duplicates and reorders; one and two way partitions; half-open links that swallow messages. |
| Processes | One event at a time from a FIFO, so a machine is never re-entered. Crash (in-flight writes still land), restart with recovery, pause, slow node, budget refusals from the production guard. |
| Agents | The server agent's glue: groups open lazily (the first agent opens all at boot), a halted open is dropped, a commit wakes the local reader before the client hears back, a read that saw a newer epoch nudges the writer, a byte cap per group. |
| Clients | Producers retry each batch with identical bytes, follow owner hints and rotate on timeouts. Consumers read cached or fresh and check each answer is contiguous. The operator sends takeovers and handoffs. |

## Faults

Store: lost replies, delayed apply (landing up to 120 s past the caller's timeout), 500s and
503s applied or not, 409s applied or not, hangs, bit flips on reads, throttling per prefix,
outage windows that fail or hang, and quorum loss. Network: delay, drop, duplicate, reorder,
partitions and half-open links. Process: crash, restart, pause and slow node. Clock: drift
and wall jumps. Every fault shows up as a trace line.

A run has an active phase and a quiet one. When the world goes quiet, faults stop, links
heal, crashed agents restart, paused ones resume and buggify turns off. The run ends when
every client is done, the store is idle and every group has its genesis.

## Buggify

The core asks `env.Buggify(site)` at a few points to push itself into rare paths.
Production's env always answers false. In simulation a run turns sites on at a rate each,
drawn per seed, and every firing is traced.

| Site | Effect |
|---|---|
| `writer.tiny_batches` | seal a batch after one request |
| `writer.delay_commit` | wait 1 to 200 ms between a segment upload and its commit create |
| `hint.fail` | drop a hint update without sending it |
| `ckpt.now` | write a checkpoint at once, even mid-takeover |
| `owner.idle_probe` | probe the slot past the head now, at most once per instant |
| `runtime.small_mailbox` | cap a group's unanswered request bytes at 4 KiB |
| `gc.eager` | reserved until the GC executor exists |

## Scenarios

| ID | Name | Stresses | Invariants |
|---|---|---|---|
| SC-01 | single-writer-happy-path | one agent, no faults: every batch acked, no alert | INV-01 to INV-05 |
| SC-03 | ambiguous-commit | lost replies, errors, 409s and hangs on commit creates | INV-01, INV-06 |
| SC-04 | delayed-apply | creates landing long after timeouts, across crashes and takeovers | INV-07, INV-10 |
| SC-05 | takeover-storm | owner crashes every few seconds, takeovers and handoffs racing them | INV-07, INV-11, INV-13 |

Each scenario draws its workload (topics, partitions, clients, sizes) and, swarm style, which
fault kinds and buggify sites are on and how hard, from the seed.

## Checks

Online: a producer refused a fresh sequence (INV-06), a fetch that skips or repeats an offset
(INV-05), a fresh read behind what was already read (INV-04), a batch decided more than a
minute after the world went quiet (INV-15).

At the end, over the store's final contents: every chain replays through the reference model
with rule 4 (INV-02, 06, 07, 08, 10); every block is read and matches its hash and count
(INV-09); every acked batch is in the log at its acked offsets with its bytes (INV-01); every
record a consumer read is there (INV-04); no two agents commit at one epoch (INV-13); every
live writer's state and every checkpoint equals replay at its head (INV-11, INV-12); every
group has a genesis and the run settled (INV-15); no alert outside `uncertain`,
`budget_exhausted` and `corrupt_checkpoint` (ALERT).

## When a seed fails

```sh
pipberry sim run --scenario SC-05 --seed <seed> --trace > trace.txt
pipberry sim run --scenario SC-05 --seed <seed> --dump ./snap
pipberry debug chain orders.g0 --dir ./snap
```

The same seed gives the same trace on any machine. Fix the bug with a unit test that fails
first, then rerun the seed.

## Rules

`internal/sim` follows the core's determinism rules and pipberrylint checks it: no wall clock,
no global randomness, no goroutines, channels or maps iterated in an order that matters. The
CLI's sweep runs seeds on parallel workers, one world each, so results do not depend on
scheduling.
