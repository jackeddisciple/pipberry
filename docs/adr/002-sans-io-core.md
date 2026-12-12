# ADR-002: Sans-I/O core with an effect interface

- Status: Accepted
- Date: 2026-12-12

## Context

Pipberry's claims rest on a simulator running the same protocol code that ships. Go gives no
control over goroutine scheduling, map order, timers or the network, so code that touches them
directly cannot be replayed from a seed. Bugs in this kind of system live in rare
interleavings: a commit response lost after it landed, a delayed create racing a takeover, a
timer firing during a read-back.

## Decision

- Every protocol component in `internal/core` is a state machine with one method:
  `Handle(ev Event, env Env) []Effect`. It never performs I/O, reads a clock, sleeps, starts a
  goroutine or draws global randomness.
- Events are a closed set: `Start`, `Request`, `StoreResult` and `TimerFired`. Effects are a
  closed set: `StorePut`, `StoreGet`, `StoreList`, `SetTimer` and `Reply`.
- Every store effect carries an ID that comes back on its result. Effects from one call may
  complete in any order, and machines match results by ID only. Timers are never canceled.
  A machine ignores timer IDs it no longer waits for.
- Time, randomness and buggify come only from `env`. Attempt IDs and segment names are drawn
  from it, so they reproduce under a seed.
- Drivers are the only place where time, concurrency and I/O exist:
  - `internal/core/coretest` runs machines one effect at a time on a manual clock, in FIFO or
    seeded random completion order.
  - `internal/runtime` runs one actor per machine with bounded executor pools per operation
    class, real timers and byte backpressure.
  - The simulator will be a third driver.
- `pipberrylint` rejects clock reads and global randomness in core packages. `make check`
  and CI run it, and planted violations in its tests keep it from rotting.

## Consequences

- The same machine gives the identical effect log under both drivers. A test holds this for
  a machine that does writes, reads, lists and timers.
- Completion order is an input, so tests can explore it. The writer property test shuffles
  every completion.
- Machines carry explicit state for every in-flight request. That is more code than a
  blocking style, but every intermediate state is visible and testable.
- Retry policy, deadlines and backoff live in the core as timers, never inside the store
  adapter or the runtime.
- The runtime bounds request bytes, not the length of an actor's inbox. Store results and
  timer firings answer effects the machine already issued: refusing or dropping one would
  lose an outcome the protocol has to see, and their number is already bounded by the effects
  in flight. Client requests are the only events that can grow without limit, so they are
  what is capped (64 MiB per group, 512 MiB per agent), failing fast with `UNAVAILABLE`
  instead of queueing.

## Alternatives considered

- Blocking code with injected interfaces for clock, store and network: easy to write, but
  goroutine scheduling stays outside the test's control, so failures do not replay.
- Running the engine on a forked or patched Go runtime, or as WebAssembly under a
  deterministic host: replays everything, but ties the project to toolchain internals and
  makes debugging and profiling harder.
- Model checking a separate specification (TLA+): valuable for the protocol, but it checks a
  model rather than the code that ships. It could complement this later.
