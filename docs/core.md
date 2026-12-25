# Core and runtime

Every protocol component is a state machine in `internal/core`, and so is
[liveness](protocols/liveness.md) in `internal/liveness`. Machines never do I/O. They
take an event and return effects, and a driver carries the effects out. The design is recorded
in [ADR-002](adr/002-sans-io-core.md).

## Machines

```go
type Machine interface {
	Handle(ev Event, env env.Env) []Effect
}
```

| Events | Effects |
|---|---|
| `Start`, `Request{From, Body}`, `StoreResult{ID, Outcome, ...}`, `TimerFired{ID}`, `Answer{ID, Body}` | `StorePut`, `StoreGet`, `StoreList`, `StoreDelete`, `SetTimer`, `Reply{To, Body}`, `Alert{Code, Reason, Objects}`, `Tell{Body}`, `Ask{ID, Body}` |

- Each store effect and timer carries an ID that comes back with its result. Effects can
  complete in any order.
- Timers are never canceled. A machine ignores an ID it no longer waits for.
- `Alert` reports what an operator must see: an impossible record, a read-after-write
  violation, a refused store call, an exhausted request budget, a corrupt chain or
  checkpoint, a commit left uncertain. It carries the stored bytes involved so the verifier
  can look at them. Nothing comes back from it.
- `Tell` passes news to the host: a writer tells who owns its group whenever that changes
  (`ownership.Holding`), where it is at (`writer.Standing`) and how each of its commits went
  (`writer.Attempt`), liveness tells what to do about a group (`liveness.Order`). Nothing
  comes back from it either.
- An `Attempt` has the ID that is in the record, one of six outcomes and when each stage was
  over. The clients whose batches it was for get the same one with their answer. Metrics, logs
  and traces are made of these, so the core needs none of the three.
- `Ask` sends a request to another machine of the same host, which knows by the body who takes it.
  The reply comes back as the `Answer` with the same ID, unless one of the two is gone by then. A
  writer asks the packer to store its blocks (`packer.Offer`).
- A `Request` with `From` 0 is a notice and gets no reply: the agent tells a writer that a
  read saw a newer epoch (`writer.Observe`).
- `StoreGet.Reserved` marks a read that decides a write already sent. A request budget lets
  it spend the reserve that every other request is refused.
- `StoreDelete` is for the collector alone ([retention](protocols/retention.md)).
- Time, randomness and buggify come only from `env`. Attempt IDs and segment keys are drawn
  from `env.Rand()`, so a seed reproduces them.
- Result codes are closed: `OK`, `COMMITTED`, `DUPLICATE`, `NOT_OWNER`, `UNKNOWN_RESULT`,
  `UNAVAILABLE`, `OUT_OF_ORDER_SEQUENCE`, `UNKNOWN_PRODUCER`, `INVALID_REQUEST`,
  `TOPIC_NOT_FOUND`, `OFFSET_OUT_OF_RANGE` and `OFFSET_CONFLICT`. The zero value is invalid.

## Drivers

**Scripted (`internal/core/coretest`)** runs any number of machines against one store on a
manual clock, one effect at a time. Completion order is FIFO or a seeded shuffle. It can record
every `Handle` call, intercept store effects, pause and resume a machine as a stopped process,
crash one with or without its queued writes, and run until idle or for a span of virtual time.
It keeps every alert with the node that raised it, and panics on a double reply, a reply to
an unknown client, or an effect it does not know.

**Simulator (`internal/sim`)** hosts the same machines in simulated agents under virtual
time, with a scheduled store, network, clocks and faults, all drawn from one seed. See
[simulation](simulation.md).

**Runtime (`internal/runtime`)** is the production driver:

- One actor per machine, with one goroutine. Events for a machine are handled one at a time,
  in arrival order. The inbox has no count limit, because store results and timers must never
  be refused; requests are bounded by bytes instead (below and ADR-002).
- Store effects run in one pool per operation class, so a flood of segment uploads cannot
  starve commit creates.
- Within a pool, groups take turns and none holds more than three quarters of the places. A
  call that runs past `StallAfter` gives its place away, up to four times the pool, so groups
  whose calls hang do not add up to a full pool. A fault in one group never blocks another.
- The topic catalog and the offsets machine serve many topics and consumer groups with one
  actor. They name a lane per key (`runtime.Laned`), and the pools treat a lane as a group.
- All actors of an agent read one clock. An `Ask` goes straight into the other actor's inbox and
  counts against no cap: what it carries belongs to requests that already do.
- Timers use `time.AfterFunc`. Replies go to the waiting caller. Alerts go to `OnAlert`, which
  the agent logs at error level with the objects attached: short text inline, anything else
  by size and SHA-256. `Stop` ends one actor and frees its name, so a group that halted while
  opening can be opened again.
- Backpressure is by bytes. A request that would push its group or the whole agent over its
  cap fails at once with `ErrUnavailable` and is never queued. Its reservation is held until
  the reply, even if the caller gave up.

| Setting | Default |
|---|---|
| Segment PUTs at once | 8 |
| Other PUTs at once | 16 |
| GETs at once | 32 |
| LISTs at once | 4 |
| `StallAfter` | 1 s |
| Buffered bytes per group | 64 MiB |
| Buffered bytes per agent | 512 MiB |
| Overhead charged per request | 64 bytes |

## Writer housekeeping

Each knob is off at zero in the core, so scripted tests stay idle; the agent turns them on.

| Setting | Agent default | Does |
|---|---|---|
| `IdleProbe` | 2 s | An idle owner reads the slot past its head to notice a takeover |
| `MinDwell` | 30 s | A handoff inside it needs `Force` |
| `CheckpointEvery`, `CheckpointBlocks`, `CheckpointInterval` | 1,000 commits, 16,384 appends, 5 min | Background checkpoint writes, whichever comes first |
| `HintEvery`, `HintInterval` | 64 commits, 10 s | `hint.json` rewrites with If-Match |

A test runs the same machine under both drivers and requires identical effect logs.

## Buggify

`env.Buggify(site)` lets a machine push itself into a rare path. The sites are constants in
`internal/env` (`env.Sites()` lists them); production's env always answers false, and the
simulator turns sites on per seed. The writer asks at `writer.tiny_batches`,
`writer.delay_commit`, `writer.slow_takeover`, `hint.fail`, `ckpt.now` and `owner.idle_probe`; the
reader at `reader.rest`; the runtime and the simulated agent at `runtime.small_mailbox`. `gc.eager`
starts another collection at once.

## pipberrylint

`tools/pipberrylint` is a `go/analysis` checker that runs in `make check` and CI. In
`internal/core/...`, `internal/liveness`, `internal/check/refmodel`, `internal/check/history` and
the simulator, `internal/sim/...`, it rejects:

- `time.Now`, `Since`, `Until`, `Sleep`, `After`, `AfterFunc`, `Tick`, `NewTimer` and
  `NewTicker`;
- every package-level function of `math/rand`, `math/rand/v2` and `crypto/rand`;
- importing `crypto/rand`.

Test files are exempt. A method on a `*rand.Rand` that came from `env.Rand()` is allowed.
Planted violations in its tests keep it from rotting.
